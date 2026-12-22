//! Gecomprimeerde opslag onder echte SQLite: lange willekeurige werklasten
//! tegen een ongecomprimeerde referentie, begrensde groei, twee eigenaren op
//! één schijf, conversie, beschadigde containers en stroomuitval tijdens elke
//! fase van een commit. De C-runtime is procesglobaal: de toetsen nemen om
//! de beurt het slot en starten elk hun eigen engine.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod support;
use replica_sqlite::compress::{self, Compressed, Format, Heap, Maps, Policy};
use replica_sqlite::{Connection, Engine, OpenFlags, Storage, Value};
use std::collections::hash_map::DefaultHasher;
use std::ffi::{CStr, CString};
use std::hash::{Hash, Hasher};
use std::sync::Mutex;
use support::disk::{Disk, State, Vol, disk};

static RUNTIME: Mutex<()> = Mutex::new(());

/// Draait `f` met de enige SQLite-engine van het proces.
fn with_engine(f: impl FnOnce(&Engine<'_, Vol>)) {
    let _guard = RUNTIME.lock().unwrap_or_else(|e| e.into_inner());
    let mut heap = vec![0_u64; 2 << 20];
    let mut base = Vol::new(&disk(1));
    // SAFETY: Het slot houdt dit de enige SQLite-runtime van het proces.
    let engine = unsafe { Engine::initialize(&mut heap, &mut base) }.unwrap();
    f(&engine);
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

/// Een JSON-document zoals een host-app ze opslaat, ongeveer `len` bytes.
fn body(rng: &mut Rng, len: usize) -> String {
    let mut s = String::with_capacity(len + 200);
    while s.len() < len {
        let n = rng.below(100_000);
        s.push_str(&format!(
            "{{\"Id\":\"articles/{n}\",\"Name\":\"Rosa Red Naomi {n}\",\"Price\":{}.{:02},\"Stock\":{},\"Tags\":[\"rose\",\"red\",\"{}\"],\"Supplier\":\"suppliers/{}\"}}",
            rng.below(50),
            rng.below(100),
            rng.below(1000),
            rng.below(7),
            rng.below(40)
        ));
    }
    s.truncate(len);
    s
}

/// Willekeurige bytes: onsamendrukbare pagina's.
fn noise(rng: &mut Rng, len: usize) -> Vec<u8> {
    (0..len).map(|_| rng.next() as u8).collect()
}

fn exec<B: Storage>(db: &mut Connection<'_, '_, B>, sql: &str) {
    let sql = CString::new(sql).unwrap();
    db.execute(&sql)
        .unwrap_or_else(|e| panic!("{e} in {sql:?}"));
}

fn try_exec<B: Storage>(db: &mut Connection<'_, '_, B>, sql: &str) -> replica_sqlite::Result {
    db.execute(&CString::new(sql).unwrap())
}

fn run<B: Storage>(db: &mut Connection<'_, '_, B>, sql: &CStr, args: &[Value<'_>]) {
    let mut s = db.prepare(sql).unwrap();
    for (i, a) in args.iter().enumerate() {
        s.bind(i as u32 + 1, dup(a)).unwrap();
    }
    while s.step().unwrap() {}
}

#[expect(clippy::needless_match, reason = "Value heeft geen Clone")]
fn dup<'a>(v: &Value<'a>) -> Value<'a> {
    match *v {
        Value::Null => Value::Null,
        Value::Integer(n) => Value::Integer(n),
        Value::Real(r) => Value::Real(r),
        Value::Text(t) => Value::Text(t),
        Value::Blob(b) => Value::Blob(b),
    }
}

fn integer<B: Storage>(db: &mut Connection<'_, '_, B>, sql: &CStr) -> i64 {
    let mut s = db.prepare(sql).unwrap();
    assert!(s.step().unwrap());
    let Value::Integer(n) = s.column(0).unwrap() else {
        panic!("integer expected")
    };
    n
}

fn integrity<B: Storage>(db: &mut Connection<'_, '_, B>) {
    let mut s = db.prepare(c"PRAGMA integrity_check").unwrap();
    assert!(s.step().unwrap());
    assert_eq!(s.column(0).unwrap(), Value::Text("ok"));
}

/// Een vingerafdruk van alle rijen.
fn digest<B: Storage>(db: &mut Connection<'_, '_, B>) -> u64 {
    let mut h = DefaultHasher::new();
    let mut s = db
        .prepare(c"SELECT id, kind, body FROM docs ORDER BY id")
        .unwrap();
    while s.step().unwrap() {
        match s.column(0).unwrap() {
            Value::Integer(n) => n.hash(&mut h),
            v => panic!("{v:?}"),
        }
        format!("{:?}", s.column(1).unwrap()).hash(&mut h);
        match s.column(2).unwrap() {
            Value::Text(t) => t.hash(&mut h),
            Value::Blob(b) => b.hash(&mut h),
            Value::Null => 0.hash(&mut h),
            v => panic!("{v:?}"),
        }
    }
    h.finish()
}

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS docs(id INTEGER PRIMARY KEY, kind TEXT, body BLOB); \
                      CREATE INDEX IF NOT EXISTS docs_kind ON docs(kind)";

/// Eén willekeurige transactie op beide verbindingen tegelijk.
fn transaction<A: Storage, B: Storage>(
    rng: &mut Rng,
    dbs: &mut (&mut Connection<'_, '_, A>, &mut Connection<'_, '_, B>),
    big: bool,
) {
    let ops = 1 + rng.below(if big { 200 } else { 12 });
    exec(dbs.0, "BEGIN");
    exec(dbs.1, "BEGIN");
    for _ in 0..ops {
        let id = rng.below(3000) as i64;
        let kind = format!("k{}", rng.below(20));
        match rng.below(10) {
            0..=3 => {
                let len = (rng.below(4) * rng.below(3000)) as usize + 20;
                let b = body(rng, len);
                let args = [Value::Integer(id), Value::Text(&kind), Value::Text(&b)];
                let sql = c"INSERT OR REPLACE INTO docs(id, kind, body) VALUES(?1, ?2, ?3)";
                run(dbs.0, sql, &args);
                run(dbs.1, sql, &args);
            }
            4..=5 => {
                let len = rng.below(9000) as usize + 1;
                let b = body(rng, len);
                let args = [Value::Text(&b), Value::Integer(id)];
                let sql = c"UPDATE docs SET body = ?1 WHERE id = ?2";
                run(dbs.0, sql, &args);
                run(dbs.1, sql, &args);
            }
            6 => {
                let n = rng.below(40) as i64;
                let args = [Value::Integer(id), Value::Integer(id + n)];
                let sql = c"DELETE FROM docs WHERE id BETWEEN ?1 AND ?2";
                run(dbs.0, sql, &args);
                run(dbs.1, sql, &args);
            }
            7 => {
                let n = rng.below(20000) as usize + 1;
                let b = noise(rng, n);
                let args = [Value::Integer(id), Value::Text(&kind), Value::Blob(&b)];
                let sql = c"INSERT OR REPLACE INTO docs(id, kind, body) VALUES(?1, ?2, ?3)";
                run(dbs.0, sql, &args);
                run(dbs.1, sql, &args);
            }
            _ => {
                let args = [Value::Text(&kind), Value::Integer(id)];
                let sql = c"UPDATE docs SET kind = ?1 WHERE id >= ?2 AND id < ?2 + 25";
                run(dbs.0, sql, &args);
                run(dbs.1, sql, &args);
            }
        }
    }
    if rng.below(8) == 0 {
        exec(dbs.0, "ROLLBACK");
        exec(dbs.1, "ROLLBACK");
    } else {
        exec(dbs.0, "COMMIT");
        exec(dbs.1, "COMMIT");
    }
}

fn logical(c: &mut Compressed<Vol>, name: &CStr) -> Vec<u8> {
    let id = c.open(name, replica_sqlite::OpenFlags(2)).unwrap();
    let n = c.size(id).unwrap() as usize;
    let mut v = vec![0u8; n];
    let mut at = 0;
    while at < n {
        let got = c.read(id, at as u64, &mut v[at..]).unwrap();
        assert!(got > 0);
        at += got;
    }
    c.close(id).unwrap();
    v
}

fn physical(d: &Disk, name: &str) -> usize {
    d.borrow().len(name).unwrap()
}

#[test]
fn random_workload_matches_reference() {
    for (seed, page) in [(7_u64, 4096_u32), (11, 16384), (13, 1024)] {
        with_engine(|engine| {
            let cd = disk(seed);
            let pd = disk(seed + 1);
            let mut cs = Compressed::new(Vol::new(&cd), Policy::compressed());
            let mut ps = Vol::new(&pd);
            let mut rng = Rng(seed.wrapping_mul(0x2545_F491_4F6C_DD1D) | 1);
            for round in 0..6 {
                {
                    let mut a = engine.open_with(c"main.db", &mut cs).unwrap();
                    let mut b = engine.open_with(c"main.db", &mut ps).unwrap();
                    if round == 0 {
                        exec(&mut a, &format!("PRAGMA page_size={page}"));
                        exec(&mut b, &format!("PRAGMA page_size={page}"));
                    }
                    exec(&mut a, SCHEMA);
                    exec(&mut b, SCHEMA);
                    for t in 0..150 {
                        transaction(&mut rng, &mut (&mut a, &mut b), t % 37 == 0);
                        if t % 50 == 49 {
                            assert_eq!(
                                digest(&mut a),
                                digest(&mut b),
                                "seed {seed} round {round} t {t}"
                            );
                        }
                    }
                    if round % 2 == 1 {
                        exec(&mut a, "VACUUM");
                        exec(&mut b, "VACUUM");
                    }
                    if round == 4 {
                        // Krimp: bijna alles weg, dan VACUUM.
                        exec(&mut a, "DELETE FROM docs WHERE id > 200; VACUUM");
                        exec(&mut b, "DELETE FROM docs WHERE id > 200; VACUUM");
                    }
                    integrity(&mut a);
                    assert_eq!(digest(&mut a), digest(&mut b));
                    assert_eq!(
                        integer(&mut a, c"PRAGMA page_size"),
                        i64::from(page),
                        "SQLite's paginamaat"
                    );
                }
                // Een paar kleine commits: de schoonmaker ruimt na VACUUM of een
                // grote DELETE op en het bestand krimpt.
                {
                    let mut a = engine.open_with(c"main.db", &mut cs).unwrap();
                    let mut b = engine.open_with(c"main.db", &mut ps).unwrap();
                    for i in 0..30 {
                        let sql = format!(
                            "INSERT OR REPLACE INTO docs VALUES({}, 'tick', 'x')",
                            100_000 + i % 3
                        );
                        exec(&mut a, &sql);
                        exec(&mut b, &sql);
                    }
                }
                // Gesloten: de logische bytes zijn die van de referentie.
                let raw = pd.borrow().bytes("main.db").unwrap();
                assert_eq!(
                    logical(&mut cs, c"main.db"),
                    raw,
                    "seed {seed} round {round}"
                );
                assert_eq!(
                    compress::detect(&mut Vol::new(&cd), c"main.db").unwrap(),
                    Format::Compressed
                );
                // En een verse eigenaar leest dezelfde staat van de schijf.
                let mut fresh = Compressed::new(Vol::new(&cd), Policy::compressed());
                assert_eq!(logical(&mut fresh, c"main.db"), raw);
                let id = cs.open(c"main.db", replica_sqlite::OpenFlags(2)).unwrap();
                let st = cs.stats(id).unwrap().unwrap();
                cs.close(id).unwrap();
                eprintln!("page={page} round={round} logical={} {st:?}", raw.len());
                // Begrensd: levend plus hoogstens een derde, het metadatagebied en
                // een handvol segmenten speling.
                assert!(
                    st.physical <= st.live * 3 / 2 + 24 * 65536,
                    "page={page} round={round} {st:?}"
                );
            }
        });
    }
}

#[test]
fn free_space_reuse_keeps_the_file_bounded() {
    with_engine(|engine| {
        let cd = disk(3);
        let mut cs = Compressed::new(Vol::new(&cd), Policy::compressed());
        let mut rng = Rng(99);
        let mut db = engine.open_with(c"main.db", &mut cs).unwrap();
        exec(&mut db, "PRAGMA page_size=16384");
        exec(&mut db, SCHEMA);
        // Een vaste set van 2000 documenten, steeds opnieuw geschreven.
        exec(&mut db, "BEGIN");
        for id in 0..2000 {
            let b = body(&mut rng, 1500);
            run(
                &mut db,
                c"INSERT INTO docs(id, kind, body) VALUES(?1, 'a', ?2)",
                &[Value::Integer(id), Value::Text(&b)],
            );
        }
        exec(&mut db, "COMMIT");
        let mut peak = 0usize;
        let mut sizes = Vec::new();
        for t in 0..3000 {
            exec(&mut db, "BEGIN");
            for _ in 0..1 + rng.below(6) {
                let id = rng.below(2000) as i64;
                let n = 500 + rng.below(2500) as usize;
                let b = body(&mut rng, n);
                run(
                    &mut db,
                    c"UPDATE docs SET body = ?1 WHERE id = ?2",
                    &[Value::Text(&b), Value::Integer(id)],
                );
            }
            exec(&mut db, "COMMIT");
            let p = physical(&cd, "main.db");
            peak = peak.max(p);
            if t % 500 == 499 {
                sizes.push(p);
            }
        }
        integrity(&mut db);
        let logical = integer(&mut db, c"PRAGMA page_count") as usize * 16384;
        drop(db);
        let id = cs.open(c"main.db", replica_sqlite::OpenFlags(2)).unwrap();
        let st = cs.stats(id).unwrap().unwrap();
        let (phys, live) = (st.physical, st.live);
        cs.close(id).unwrap();
        eprintln!("logical={logical} physical={phys} live={live} peak={peak} sizes={sizes:?}");
        // Dood en vrij samen hoogstens ongeveer een derde boven de levende
        // bytes, plus het metadatagebied en een paar segmenten speling.
        let slack = 16 * 65536;
        assert!(phys <= live * 3 / 2 + slack, "physical {phys} live {live}");
        assert!(peak as u64 <= live * 2 + slack, "peak {peak} live {live}");
        // Na de opwarming groeit het niet meer.
        let (first, last) = (sizes[1], *sizes.last().unwrap());
        assert!(last <= first + first / 5, "{sizes:?}");
        // Alles weg en VACUUM: het bestand krimpt mee.
        let mut db = engine.open_with(c"main.db", &mut cs).unwrap();
        exec(&mut db, "DELETE FROM docs WHERE id >= 100; VACUUM");
        integrity(&mut db);
        for _ in 0..20 {
            // Een paar kleine commits laten de schoonmaker de staart opruimen.
            exec(&mut db, "UPDATE docs SET kind = 'b' WHERE id = 1");
        }
        drop(db);
        let small = physical(&cd, "main.db");
        eprintln!("after vacuum physical={small}");
        assert!((small as u64) < phys / 4, "after vacuum {small} vs {phys}");
    });
}

#[test]
fn plain_files_stay_plain_and_both_formats_mix() {
    with_engine(|engine| {
        let d = disk(5);
        // Een bestaande, ongecomprimeerde database.
        {
            let mut v = Vol::new(&d);
            let mut db = engine.open_with(c"old.db", &mut v).unwrap();
            exec(&mut db, SCHEMA);
            exec(&mut db, "INSERT INTO docs VALUES(1, 'x', 'old')");
        }
        let mut cs = Compressed::new(Vol::new(&d), Policy::compressed());
        {
            let mut db = engine.open_with(c"old.db", &mut cs).unwrap();
            exec(&mut db, "INSERT INTO docs VALUES(2, 'x', 'via compressed')");
            integrity(&mut db);
            assert_eq!(integer(&mut db, c"SELECT count(*) FROM docs"), 2);
        }
        assert_eq!(
            &d.borrow().bytes("old.db").unwrap()[..16],
            b"SQLite format 3\0"
        );
        // Een nieuwe naast de oude, in één verbinding (ATTACH).
        {
            let mut db = engine.open_with(c"new.db", &mut cs).unwrap();
            exec(&mut db, SCHEMA);
            exec(&mut db, "ATTACH 'old.db' AS o");
            exec(&mut db, "INSERT INTO docs SELECT * FROM o.docs");
            exec(&mut db, "INSERT INTO o.docs VALUES(3, 'y', 'both')");
            integrity(&mut db);
        }
        assert_eq!(&d.borrow().bytes("new.db").unwrap()[..8], &compress::MAGIC);
        assert_eq!(
            &d.borrow().bytes("old.db").unwrap()[..16],
            b"SQLite format 3\0"
        );
        // Met `Policy::plain` ontstaat niets nieuws gecomprimeerd, maar een
        // bestaande container blijft leesbaar.
        let mut plain = Compressed::new(Vol::new(&d), Policy::plain());
        {
            let mut db = engine.open_with(c"new.db", &mut plain).unwrap();
            assert_eq!(integer(&mut db, c"SELECT count(*) FROM docs"), 2);
            exec(&mut db, "INSERT INTO docs VALUES(9, 'z', 'later')");
        }
        {
            let mut db = engine.open_with(c"third.db", &mut plain).unwrap();
            exec(&mut db, SCHEMA);
        }
        assert_eq!(
            &d.borrow().bytes("third.db").unwrap()[..16],
            b"SQLite format 3\0"
        );
        // Sidecars zijn nooit containers.
        assert!(
            d.borrow()
                .bytes("new.db-journal")
                .is_none_or(|j| j.get(..8) != Some(&compress::MAGIC[..]))
        );
    });
}

#[test]
fn two_owners_see_each_others_commits() {
    with_engine(|engine| {
        let d = disk(17);
        let mut sql = Compressed::new(Vol::new(&d), Policy::compressed());
        let mut sync = Compressed::new(Vol::new(&d), Policy::compressed());
        let mut rng = Rng(5);
        let mut db = engine.open_with(c"main.db", &mut sql).unwrap();
        exec(&mut db, "PRAGMA page_size=4096");
        exec(&mut db, SCHEMA);
        for round in 0..60 {
            if round == 30 {
                // Zonder sync van SQLite (offline werk, migrate): de afronding van het
                // journal is de commit, en de andere eigenaar ziet hem meteen.
                exec(&mut db, "PRAGMA synchronous=OFF");
            }
            if round == 45 {
                exec(&mut db, "PRAGMA journal_mode=TRUNCATE");
            }
            exec(&mut db, "BEGIN");
            for _ in 0..1 + rng.below(if round % 9 == 0 { 400 } else { 5 }) {
                let n = 100 + rng.below(3000) as usize;
                let b = body(&mut rng, n);
                run(
                    &mut db,
                    c"INSERT OR REPLACE INTO docs(id, kind, body) VALUES(?1, 'a', ?2)",
                    &[Value::Integer(rng.below(5000) as i64), Value::Text(&b)],
                );
            }
            exec(&mut db, "COMMIT");
            // De verbinding blijft open (EXCLUSIVE); de andere eigenaar leest
            // het bestand en ziet precies de gecommitte staat.
            let raw = logical(&mut sync, c"main.db");
            let again = logical(&mut sync, c"main.db");
            assert_eq!(raw, again);
            let mut check = Compressed::new(Vol::new(&d), Policy::compressed());
            assert_eq!(logical(&mut check, c"main.db"), raw, "round {round}");
            // En dat is wat SQLite ziet: dezelfde rijen via de verse eigenaar.
            let mut fresh = Compressed::new(Vol::new(&d), Policy::compressed());
            let mut other = engine.open_with(c"main.db", &mut fresh).unwrap();
            assert_eq!(digest(&mut other), digest(&mut db), "round {round}");
        }
        integrity(&mut db);
    });
}

#[test]
fn vacuum_into_converts_to_compressed_16k() {
    with_engine(|engine| {
        let d = disk(23);
        let mut rng = Rng(77);
        let want;
        {
            let mut v = Vol::new(&d);
            let mut db = engine.open_with(c"old.db", &mut v).unwrap();
            exec(&mut db, "PRAGMA page_size=4096");
            exec(&mut db, SCHEMA);
            exec(&mut db, "BEGIN");
            for id in 0..3000 {
                let b = body(&mut rng, 800);
                run(
                    &mut db,
                    c"INSERT INTO docs(id, kind, body) VALUES(?1, 'k', ?2)",
                    &[Value::Integer(id), Value::Text(&b)],
                );
            }
            exec(&mut db, "COMMIT");
            want = digest(&mut db);
        }
        let mut cs = Compressed::new(Vol::new(&d), Policy::compressed());
        {
            let mut db = engine.open_with(c"old.db", &mut cs).unwrap();
            exec(&mut db, "PRAGMA page_size=16384; VACUUM INTO 'new.db'");
        }
        let old = d.borrow().len("old.db").unwrap();
        let new = d.borrow().len("new.db").unwrap();
        eprintln!("convert: plain 4k {old} -> compressed 16k {new}");
        assert_eq!(&d.borrow().bytes("new.db").unwrap()[..8], &compress::MAGIC);
        assert!(new * 3 < old, "{new} vs {old}");
        let mut fresh = Compressed::new(Vol::new(&d), Policy::compressed());
        let mut db = engine.open_with(c"new.db", &mut fresh).unwrap();
        assert_eq!(integer(&mut db, c"PRAGMA page_size"), 16384);
        integrity(&mut db);
        assert_eq!(digest(&mut db), want);
    });
}

#[test]
fn damaged_containers_give_errors_not_panics() {
    with_engine(|engine| {
        let d = disk(29);
        let mut rng = Rng(31);
        {
            let mut cs = Compressed::new(Vol::new(&d), Policy::compressed());
            let mut db = engine.open_with(c"main.db", &mut cs).unwrap();
            exec(&mut db, SCHEMA);
            for i in 0..300 {
                let b = body(&mut rng, 2000);
                run(
                    &mut db,
                    c"INSERT INTO docs(id, kind, body) VALUES(?1, 'a', ?2)",
                    &[Value::Integer(i), Value::Text(&b)],
                );
            }
        }
        let good = d.borrow().bytes("main.db").unwrap();
        let mut errors = 0;
        for trial in 0..300 {
            let mut bad = good.clone();
            match trial % 3 {
                0 => {
                    for _ in 0..1 + rng.below(8) {
                        let at = rng.below(bad.len() as u64) as usize;
                        bad[at] ^= 1 << rng.below(8);
                    }
                }
                1 => {
                    let at = rng.below(bad.len() as u64) as usize;
                    let n = (rng.below(4096) as usize).min(bad.len() - at);
                    for b in &mut bad[at..at + n] {
                        *b = rng.next() as u8;
                    }
                }
                _ => bad.truncate(rng.below(bad.len() as u64) as usize),
            }
            let d2 = disk(trial);
            d2.borrow_mut().put("main.db", bad);
            let mut cs = Compressed::new(Vol::new(&d2), Policy::compressed());
            let outcome = engine.open_with(c"main.db", &mut cs).and_then(|mut db| {
                db.execute(c"SELECT count(*), sum(length(body)) FROM docs")?;
                let mut s = db.prepare(c"PRAGMA integrity_check")?;
                s.step()?;
                Ok(())
            });
            if outcome.is_err() {
                errors += 1;
            }
        }
        eprintln!("damaged: {errors} of 300 gave an error");
        assert!(errors > 50);
    });
}

#[test]
fn big_pages_in_a_paged_engine_survive_a_big_transaction() {
    // Een paginacache in slots van 16 KiB (`initialize_paged`): een transactie van
    // tientallen MiB aan 16 KiB-pagina's in een heap van 16 MiB loopt niet vol.
    let _guard = RUNTIME.lock().unwrap_or_else(|e| e.into_inner());
    let mut heap = vec![0_u64; 2 << 20];
    let mut base = Vol::new(&disk(2));
    // SAFETY: Het slot houdt dit de enige SQLite-runtime van het proces.
    let engine = unsafe { Engine::initialize_paged(&mut heap, &mut base, 16384) }.unwrap();
    let d = disk(19);
    let mut cs = Compressed::new(Vol::new(&d), Policy::compressed());
    let mut db = engine.open_with(c"main.db", &mut cs).unwrap();
    exec(&mut db, "PRAGMA page_size=16384");
    exec(&mut db, SCHEMA);
    let mut rng = Rng(4242);
    exec(&mut db, "BEGIN");
    for id in 0..12_000 {
        let b = body(&mut rng, 3000);
        run(
            &mut db,
            c"INSERT INTO docs(id, kind, body) VALUES(?1, 'k', ?2)",
            &[Value::Integer(id), Value::Text(&b)],
        );
    }
    exec(&mut db, "COMMIT");
    exec(
        &mut db,
        "UPDATE docs SET body = body || 'x' WHERE id % 3 = 0",
    );
    assert_eq!(integer(&mut db, c"SELECT count(*) FROM docs"), 12_000);
    assert_eq!(integer(&mut db, c"PRAGMA page_size"), 16384);
    integrity(&mut db);
    // Een ongeldige paginamaat is een fout, geen engine.
    drop(db);
    drop(engine);
    let mut heap = vec![0_u64; 1 << 16];
    let mut base = Vol::new(&disk(3));
    // SAFETY: Idem; de vorige engine is weg.
    assert!(unsafe { Engine::initialize_paged(&mut heap, &mut base, 1000) }.is_err());
}

/// Eén scenario voor de stroomuitval: een schone begintoestand en één
/// transactie erbovenop.
struct Scenario {
    name: &'static str,
    setup: fn(&mut Connection<'_, '_, Compressed<Vol>>, &mut Rng),
    step: fn(&mut Connection<'_, '_, Compressed<Vol>>, &mut Rng),
}

fn fill(
    db: &mut Connection<'_, '_, Compressed<Vol>>,
    rng: &mut Rng,
    from: i64,
    n: i64,
    len: usize,
) {
    exec(db, "BEGIN");
    for id in from..from + n {
        let b = body(rng, len);
        run(
            db,
            c"INSERT OR REPLACE INTO docs(id, kind, body) VALUES(?1, 'a', ?2)",
            &[Value::Integer(id), Value::Text(&b)],
        );
    }
    exec(db, "COMMIT");
}

fn scenarios() -> Vec<Scenario> {
    vec![
        Scenario {
            name: "first commit of a new file",
            setup: |_, _| {},
            step: |db, rng| {
                exec(db, "PRAGMA page_size=4096");
                exec(db, SCHEMA);
                fill(db, rng, 0, 40, 900);
            },
        },
        Scenario {
            name: "small commit (log record)",
            setup: |db, rng| {
                exec(db, SCHEMA);
                fill(db, rng, 0, 200, 700);
            },
            step: |db, rng| fill(db, rng, 50, 3, 1200),
        },
        Scenario {
            name: "big commit (checkpoint)",
            setup: |db, rng| {
                exec(db, SCHEMA);
                fill(db, rng, 0, 100, 700);
            },
            step: |db, rng| fill(db, rng, 0, 700, 2500),
        },
        Scenario {
            name: "rewrite with cleaning",
            setup: |db, rng| {
                exec(db, SCHEMA);
                fill(db, rng, 0, 400, 2000);
                for _ in 0..6 {
                    fill(db, rng, 0, 400, 2000);
                }
            },
            step: |db, rng| fill(db, rng, 0, 300, 2100),
        },
        Scenario {
            name: "delete and vacuum (shrink)",
            setup: |db, rng| {
                exec(db, SCHEMA);
                fill(db, rng, 0, 500, 1500);
            },
            step: |db, _| exec(db, "DELETE FROM docs WHERE id > 20; VACUUM"),
        },
    ]
}

#[test]
fn power_cut_at_every_write_and_sync_of_a_commit() {
    with_engine(|engine| {
        for sc in scenarios() {
            // De begintoestand, schoon op de schijf.
            let base = disk(41);
            let mut rng = Rng(1234);
            let before = {
                let mut cs = Compressed::new(Vol::new(&base), Policy::compressed());
                let mut db = engine.open_with(c"main.db", &mut cs).unwrap();
                (sc.setup)(&mut db, &mut rng);
                let _ = try_exec(&mut db, SCHEMA);
                digest(&mut db)
            };
            let start = base.borrow().settled();
            let step_rng = rng.0;
            // Een keer zonder knip: hoeveel operaties, en de eindtoestand.
            let after;
            let total = {
                let d = std::rc::Rc::new(std::cell::RefCell::new(start.clone()));
                let mut cs = Compressed::new(Vol::new(&d), Policy::compressed());
                let mut db = engine.open_with(c"main.db", &mut cs).unwrap();
                let ops0 = d.borrow().ops;
                (sc.step)(&mut db, &mut Rng(step_rng));
                let ops = d.borrow().ops - ops0;
                after = digest(&mut db);
                ops
            };
            assert_ne!(before, after, "{}", sc.name);
            let mut outcomes = [0usize; 2];
            for cut in 1..=total + 2 {
                for seed in 0..3u64 {
                    let d: Disk = std::rc::Rc::new(std::cell::RefCell::new(start.clone()));
                    {
                        let mut cs = Compressed::new(Vol::new(&d), Policy::compressed());
                        if let Ok(mut db) = engine.open_with(c"main.db", &mut cs) {
                            let ops0 = d.borrow().ops;
                            d.borrow_mut().cut = Some(ops0 + cut);
                            let hook = std::panic::take_hook();
                            std::panic::set_hook(Box::new(|_| {}));
                            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                (sc.step)(&mut db, &mut Rng(step_rng));
                            }));
                            drop(r);
                            drop(db);
                            std::panic::set_hook(hook);
                        }
                    }
                    let crashed: State = d.borrow().crash(seed * 7919 + cut);
                    let d2: Disk = std::rc::Rc::new(std::cell::RefCell::new(crashed));
                    {
                        let mut probe = Compressed::new(Vol::new(&d2), Policy::compressed());
                        let lg = logical(&mut probe, c"main.db");
                        let jl = d2.borrow().len("main.db-journal");
                        let pre = d.borrow().len("main.db-journal");
                        if cut == 25 {
                            eprintln!(
                                "DEBUG2 logical={} hdr={:?} pages={:?} journal={jl:?} prejournal={pre:?}",
                                lg.len(),
                                &lg.get(..16),
                                lg.get(28..32)
                            );
                        }
                        if let Err(e) = probe.open(c"main.db", replica_sqlite::OpenFlags(2)) {
                            let b = d2.borrow().bytes("main.db").unwrap();
                            let j = d2.borrow().len("main.db-journal");
                            eprintln!(
                                "DEBUG {}: cut {cut} seed {seed}: {e} len={} journal={j:?} a={:?} b={:?}",
                                sc.name,
                                b.len(),
                                &b[..16.min(b.len())],
                                b.get(4096..4112)
                            );
                        }
                    }
                    let mut cs = Compressed::new(Vol::new(&d2), Policy::compressed());
                    let mut db = engine
                        .open_with(c"main.db", &mut cs)
                        .unwrap_or_else(|e| panic!("{}: cut {cut} seed {seed}: open {e}", sc.name));
                    let got = if sc.name.starts_with("first") {
                        // Vóór de eerste commit is er nog geen tabel.
                        match try_exec(&mut db, "SELECT 1 FROM docs LIMIT 1") {
                            Ok(()) => digest(&mut db),
                            Err(_) => before,
                        }
                    } else {
                        digest(&mut db)
                    };
                    let mut s = db.prepare(c"PRAGMA integrity_check").unwrap();
                    assert!(s.step().unwrap());
                    assert_eq!(
                        s.column(0).unwrap(),
                        Value::Text("ok"),
                        "{}: cut {cut} seed {seed}",
                        sc.name
                    );
                    drop(s);
                    assert!(
                        got == before || got == after,
                        "{}: cut {cut}/{total} seed {seed}: neither old nor new",
                        sc.name
                    );
                    outcomes[usize::from(got == after)] += 1;
                    // En de herstelde database blijft bruikbaar.
                    exec(
                        &mut db,
                        "INSERT OR REPLACE INTO docs VALUES(999999, 'z', 'after')",
                    );
                    integrity(&mut db);
                }
            }
            eprintln!(
                "{}: {total} ops, old={} new={}",
                sc.name, outcomes[0], outcomes[1]
            );
            assert!(outcomes[0] > 0 && outcomes[1] > 0, "{}", sc.name);
        }
    });
}

/// Alle bytes van een open handvat.
fn read_all(c: &mut Compressed<Vol>, id: replica_sqlite::FileId) -> Vec<u8> {
    let n = c.size(id).unwrap() as usize;
    let mut v = vec![0u8; n];
    let mut at = 0;
    while at < n {
        let got = c.read(id, at as u64, &mut v[at..]).unwrap();
        assert!(got > 0);
        at += got;
    }
    v
}

/// `n` samendrukbare pagina's van `page` bytes, elk met nummer en merk.
fn pages(n: usize, page: usize, mark: u8) -> Vec<u8> {
    let mut v = vec![mark; n * page];
    for (i, p) in v.chunks_mut(page).enumerate() {
        p[..8].copy_from_slice(&(i as u64).to_le_bytes());
    }
    v
}

#[test]
fn owners_on_one_maps_share_one_map_and_give_it_back() {
    with_engine(|engine| {
        let d = disk(51);
        let maps = Maps::new();
        let mut rng = Rng(8);
        let mut sql = Compressed::shared(Vol::new(&d), Policy::compressed(), &maps);
        let mut others: Vec<Compressed<Vol>> = (0..3)
            .map(|_| Compressed::shared(Vol::new(&d), Policy::compressed(), &maps))
            .collect();
        let mut db = engine.open_with(c"main.db", &mut sql).unwrap();
        exec(&mut db, "PRAGMA page_size=4096");
        exec(&mut db, SCHEMA);
        exec(&mut db, "BEGIN");
        for id in 0..3000 {
            let b = body(&mut rng, 1500);
            run(
                &mut db,
                c"INSERT INTO docs(id, kind, body) VALUES(?1, 'a', ?2)",
                &[Value::Integer(id), Value::Text(&b)],
            );
        }
        exec(&mut db, "COMMIT");
        // Wat één kaart kost: een eigenaar met eigen kaarten.
        let single = {
            let mut alone = Compressed::new(Vol::new(&d), Policy::compressed());
            let id = alone.open(c"main.db", OpenFlags(2)).unwrap();
            let h = alone.maps().heap();
            alone.close(id).unwrap();
            assert_eq!(alone.maps().heap(), Heap::default(), "closed: no map");
            h.map
        };
        assert!(single > 4096, "{single}");
        let ids: Vec<_> = others
            .iter_mut()
            .map(|o| o.open(c"main.db", OpenFlags(2)).unwrap())
            .collect();
        let h = maps.heap();
        eprintln!("4 owners: {h:?}, one map {single}");
        assert_eq!(h.files, 1);
        assert!(h.map <= single + single / 8 + 512, "{h:?} vs {single}");
        // De commits van de schrijver zien de open handvatten meteen, zonder
        // opnieuw te openen; en SQLite op een andere eigenaar ziet dezelfde rijen.
        for round in 0..20 {
            exec(&mut db, "BEGIN");
            for _ in 0..1 + rng.below(if round % 7 == 0 { 300 } else { 5 }) {
                let n = 100 + rng.below(3000) as usize;
                let b = body(&mut rng, n);
                run(
                    &mut db,
                    c"INSERT OR REPLACE INTO docs(id, kind, body) VALUES(?1, 'a', ?2)",
                    &[Value::Integer(rng.below(5000) as i64), Value::Text(&b)],
                );
            }
            if round == 10 {
                exec(&mut db, "DELETE FROM docs WHERE id % 3 = 0");
            }
            exec(&mut db, "COMMIT");
            let want = logical(
                &mut Compressed::new(Vol::new(&d), Policy::compressed()),
                c"main.db",
            );
            for (o, &id) in others.iter_mut().zip(&ids) {
                assert_eq!(read_all(o, id), want, "round {round}");
            }
            let mut other = engine.open_with(c"main.db", &mut others[0]).unwrap();
            assert_eq!(digest(&mut other), digest(&mut db), "round {round}");
            drop(other);
            assert_eq!(maps.heap().files, 1);
        }
        integrity(&mut db);
        drop(db);
        assert_eq!(maps.heap().files, 1, "still open in the others");
        for (o, id) in others.iter_mut().zip(ids) {
            o.close(id).unwrap();
        }
        assert_eq!(maps.heap(), Heap::default(), "last handle closed");
    });
}

#[test]
fn readers_see_the_committed_state_while_one_writes() {
    let d = disk(53);
    let maps = Maps::new();
    let page = 4096;
    let pol = Policy {
        create: true,
        page_size: page as u32,
    };
    let mut w = Compressed::shared(Vol::new(&d), pol, &maps);
    let mut r = Compressed::shared(Vol::new(&d), pol, &maps);
    let wid = w.open(c"t.db", OpenFlags(6)).unwrap();
    let v0 = pages(40, page, 1);
    w.write(wid, 0, &v0).unwrap();
    w.sync(wid, 3).unwrap();
    let rid = r.open(c"t.db", OpenFlags(2)).unwrap();
    assert_eq!(read_all(&mut r, rid), v0);
    // Ongecommit: pagina's overschreven, het bestand langer, een deelwrite.
    let mut v1 = v0.clone();
    let p2 = pages(7, page, 2);
    w.write(wid, 3 * page as u64, &p2).unwrap();
    v1[3 * page..10 * page].copy_from_slice(&p2);
    let p3 = pages(5, page, 3);
    w.write(wid, 40 * page as u64, &p3).unwrap();
    v1.extend_from_slice(&p3);
    w.write(wid, 20 * page as u64 + 100, b"partial").unwrap();
    v1[20 * page + 100..20 * page + 107].copy_from_slice(b"partial");
    assert_eq!(read_all(&mut w, wid), v1, "the writer sees its own writes");
    assert_eq!(read_all(&mut r, rid), v0, "a reader sees the commit");
    // Eén schrijver tegelijk.
    assert_eq!(r.write(rid, 0, &[9; 4096]).unwrap_err().code, 5);
    w.sync(wid, 3).unwrap();
    assert_eq!(read_all(&mut r, rid), v1, "after the commit, at once");
    // Krimpen: tot de commit de oude staat.
    let cut = 10 * page + 7;
    w.truncate(wid, cut as u64).unwrap();
    w.write(wid, 2 * page as u64, &pages(1, page, 4)).unwrap();
    assert_eq!(read_all(&mut r, rid), v1);
    w.sync(wid, 3).unwrap();
    let mut v2 = v1[..cut].to_vec();
    v2[2 * page..3 * page].copy_from_slice(&pages(1, page, 4));
    assert_eq!(read_all(&mut r, rid), v2);
    // Wie opent terwijl een ander alleen schrijft, deelt de kaart ook: de
    // gecommitte staat tot de commit, daarna meteen de nieuwe.
    r.close(rid).unwrap();
    w.write(wid, 0, &pages(2, page, 5)).unwrap();
    let mut late = Compressed::shared(Vol::new(&d), pol, &maps);
    let lid = late.open(c"t.db", OpenFlags(2)).unwrap();
    assert_eq!(read_all(&mut late, lid), v2);
    assert_eq!(maps.heap().files, 1);
    w.sync(wid, 3).unwrap();
    let mut v3 = v2.clone();
    v3[..2 * page].copy_from_slice(&pages(2, page, 5));
    assert_eq!(read_all(&mut late, lid), v3);
    late.close(lid).unwrap();
    assert_eq!(maps.heap().files, 1);
    w.close(wid).unwrap();
    assert_eq!(maps.heap(), Heap::default());
}

/// Zoals replica-core's installatie van een herstel: het scratchbestand
/// krijgt met een rename de naam van de database. Wie de naam daarna opent,
/// leest het nieuwe bestand, ook als een andere eigenaar het oude nog open
/// had (die houdt zijn kaart; een nieuwe opener krijgt een eigen kern).
#[test]
fn a_rename_over_a_container_gives_the_new_file_its_own_map() {
    let d = disk(57);
    let maps = Maps::new();
    let page = 512;
    let pol = Policy {
        create: true,
        page_size: page as u32,
    };
    let mut cs = Compressed::shared(Vol::new(&d), pol, &maps);
    let (old, new) = (pages(300, page, 1), pages(900, page, 7));
    for (name, data) in [(c"main.db", &old), (c"main.db.replica-restore-data", &new)] {
        let id = cs.open(name, OpenFlags(6)).unwrap();
        cs.write(id, 0, data).unwrap();
        cs.truncate(id, data.len() as u64).unwrap();
        cs.sync(id, 3).unwrap();
        cs.close(id).unwrap();
    }
    let mut other = Compressed::shared(Vol::new(&d), pol, &maps);
    let held = other.open(c"main.db", OpenFlags(2)).unwrap();
    assert_eq!(read_all(&mut other, held), old);
    // Open bij deze eigenaar: geen rename, en er verandert niets.
    let mine = cs.open(c"main.db", OpenFlags(2)).unwrap();
    assert!(
        cs.rename(c"main.db.replica-restore-data", c"main.db")
            .is_err()
    );
    cs.close(mine).unwrap();
    assert_eq!(logical(&mut cs, c"main.db"), old);
    cs.rename(c"main.db.replica-restore-data", c"main.db")
        .unwrap();
    assert!(!cs.exists(c"main.db.replica-restore-data").unwrap());
    assert_eq!(logical(&mut cs, c"main.db"), new);
    assert_eq!(
        logical(
            &mut Compressed::new(Vol::new(&d), Policy::compressed()),
            c"main.db"
        ),
        new
    );
    other.close(held).unwrap();
    assert_eq!(maps.heap(), Heap::default());
    // Een bron die er niet is: een fout, en het doel blijft.
    assert!(cs.rename(c"none", c"main.db").is_err());
    assert_eq!(logical(&mut cs, c"main.db"), new);
}

#[test]
fn a_restore_leaves_a_tight_map() {
    // Zoals replica-core's herstel: het hele bestand in één transactie in
    // stukken van 64 KiB, dan `sync`. De kaart groeide van nul.
    let d = disk(55);
    let maps = Maps::new();
    let page = 512;
    let pol = Policy {
        create: true,
        page_size: page as u32,
    };
    let mut cs = Compressed::shared(Vol::new(&d), pol, &maps);
    let id = cs.open(c"main.db", OpenFlags(6)).unwrap();
    let n = 40_000;
    let data = pages(n, page, 7);
    for chunk in data.chunks(65536).enumerate() {
        cs.write(id, (chunk.0 * 65536) as u64, chunk.1).unwrap();
    }
    cs.truncate(id, data.len() as u64).unwrap();
    cs.sync(id, 3).unwrap();
    let h = maps.heap();
    eprintln!("after restore of {n} pages: {h:?}");
    assert_eq!(h.files, 1);
    assert_eq!(h.map, n as u64 * 8, "map fits the pages");
    assert!(h.other < 64 << 10, "dirty list given back: {h:?}");
    assert_eq!(read_all(&mut cs, id), data);
    cs.close(id).unwrap();
    assert_eq!(maps.heap(), Heap::default());
}

/// Een nieuwe database die niet verder kwam dan de zoveelste write van haar
/// eerste commit (een stroomuitval, of een schijf die weigerde), en alles tot
/// daar staat er: zij opent leeg, of met de hele commit, en is bruikbaar. Met
/// alleen superblok A (128 bytes) was elke `open` een fout, voorgoed.
#[test]
fn a_new_container_opens_wherever_its_first_commit_stopped() {
    let page = 4096;
    let data = pages(20, page, 7);
    let (mut stopped, mut empty) = (0, 0);
    for cut in 1.. {
        let d = disk(59);
        d.borrow_mut().cut = Some(cut);
        let mut c = Compressed::new(Vol::new(&d), Policy::compressed());
        let id = c.open(c"t.db", OpenFlags(6)).unwrap();
        let wrote = c.write(id, 0, &data).and_then(|()| c.sync(id, 3));
        let _ = c.close(id);
        let bytes = d.borrow().bytes("t.db").unwrap();
        let d = disk(60);
        d.borrow_mut().put("t.db", bytes);
        let mut c = Compressed::new(Vol::new(&d), Policy::compressed());
        let id = c
            .open(c"t.db", OpenFlags(6))
            .unwrap_or_else(|e| panic!("after operation {cut}: {e:?}"));
        let seen = read_all(&mut c, id);
        assert!(seen.is_empty() || seen == data, "after operation {cut}");
        empty += usize::from(seen.is_empty());
        c.write(id, 0, &data).unwrap();
        c.sync(id, 3).unwrap();
        c.close(id).unwrap();
        assert_eq!(
            logical(
                &mut Compressed::new(Vol::new(&d), Policy::compressed()),
                c"t.db"
            ),
            data
        );
        // De eerste commit schreef het tweede superblok: het eerste hoeft
        // er dan niet te staan.
        assert_eq!(
            d.borrow().bytes("t.db").unwrap()[4096..4104],
            compress::MAGIC
        );
        if wrote.is_ok() {
            break;
        }
        stopped += 1;
    }
    assert!(stopped >= 8 && empty >= 6, "{stopped} {empty}");
}

#[test]
fn a_writer_gone_mid_transaction_leaves_readers_the_file() {
    let d = disk(57);
    let maps = Maps::new();
    let page = 4096;
    let pol = Policy {
        create: true,
        page_size: page as u32,
    };
    let mut r = Compressed::shared(Vol::new(&d), pol, &maps);
    let v0 = pages(12, page, 1);
    {
        let mut w = Compressed::shared(Vol::new(&d), pol, &maps);
        let wid = w.open(c"t.db", OpenFlags(6)).unwrap();
        w.write(wid, 0, &v0).unwrap();
        w.sync(wid, 3).unwrap();
        let rid = r.open(c"t.db", OpenFlags(2)).unwrap();
        w.write(wid, 0, &pages(12, page, 2)).unwrap();
        w.truncate(wid, 3 * page as u64).unwrap();
        assert_eq!(read_all(&mut r, rid), v0);
        r.close(rid).unwrap();
        let rid = r.open(c"t.db", OpenFlags(2)).unwrap();
        assert_eq!(read_all(&mut r, rid), v0, "reopened during the write");
        // `w` gaat weg zonder commit; zijn writes staan nog in de kaart.
        drop(w);
        assert_eq!(read_all(&mut r, rid), v0, "the file, read again");
        r.write(rid, 0, &pages(1, page, 3)).unwrap();
        r.sync(rid, 3).unwrap();
        r.close(rid).unwrap();
    }
    let mut v1 = v0.clone();
    v1[..page].copy_from_slice(&pages(1, page, 3));
    assert_eq!(
        logical(&mut Compressed::new(Vol::new(&d), pol), c"t.db"),
        v1,
        "the reader could write after the writer left"
    );
    assert_eq!(maps.heap(), Heap::default());
}
