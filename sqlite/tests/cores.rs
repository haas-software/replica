//! Meer cores tegelijk op één engine (`Engine` is `Sync`); op de host zijn dat
//! threads. Elke thread heeft een eigen verbinding op een eigen map: inserts,
//! scans, en om de zoveel rijen een tweede verbinding open en dicht. De
//! verbindingen delen de heap, de paginapool, de VFS-lijst en de PRNG van
//! SQLite; die staan onder zijn mutexen (`SQLITE_THREADSAFE=2`, de spinsloten
//! in `c/bridge.c`). Met `SQLITE_THREADSAFE=0` gaf dit werk SIGSEGV of SIGBUS.
//!
//! De C-runtime is procesglobaal: de toetsen in deze binary lopen om de beurt.
//!
//! De lange versies draaien op verzoek, het liefst ook in release:
//! `cargo test --release -p replica-sqlite --test cores -- --ignored --nocapture`.
use replica_sqlite::{Connection, Engine, Error as SqlError, Storage, Threads, Value, host::Dir};
use std::{
    error::Error,
    ffi::CStr,
    path::{Path, PathBuf},
    sync::Mutex,
    thread,
    time::{Duration, Instant},
};

type Fallible<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

/// Eén runtime tegelijk in dit proces.
static RUNTIME: Mutex<()> = Mutex::new(());

/// De heap van de engine: 16 MiB, waarvan 6 MiB paginapool voor alle threads.
const HEAP_WORDS: usize = 2 * 1024 * 1024;
/// Rijen per transactie.
const BATCH: i64 = 1_000;
/// Om de zoveel rijen gaat er een tweede verbinding open en dicht.
const SIDE_EVERY: i64 = 5_000;

struct Load {
    /// `Threads::Many`, of `Threads::One` voor de meting op één thread.
    mode: Threads,
    threads: usize,
    rows: i64,
    scans: usize,
}

/// Wat één thread mat: de inserts en de scans.
struct Took {
    inserts: Duration,
    scans: Duration,
}

fn scratch(name: &str) -> Fallible<PathBuf> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "replica-cores-{}-{nanos}-{name}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

fn integers<B: Storage, const N: usize>(
    db: &mut Connection<'_, '_, B>,
    sql: &CStr,
) -> Fallible<[i64; N]> {
    let mut s = db.prepare(sql)?;
    assert!(s.step()?, "a row");
    let mut out = [0; N];
    for (i, slot) in (0_u32..).zip(&mut out) {
        let Value::Integer(n) = s.column(i)? else {
            return Err("integer expected".into());
        };
        *slot = n;
    }
    Ok(out)
}

fn integrity<B: Storage>(db: &mut Connection<'_, '_, B>) -> Fallible {
    let mut s = db.prepare(c"PRAGMA integrity_check")?;
    assert!(s.step()?, "a row");
    assert_eq!(s.column(0)?, Value::Text("ok"));
    Ok(())
}

fn key(i: i64) -> i64 {
    (i * 7919) % 10_007
}

/// Het werk van één thread: een eigen verbinding op een eigen map.
fn one<B: Storage>(engine: &Engine<'_, B>, root: &Path, t: usize, load: &Load) -> Fallible<Took> {
    let mut dir = Dir::volatile(root.join(format!("t{t}")))?;
    let mut side = Dir::volatile(root.join(format!("t{t}-side")))?;
    let mut db = engine.open_with(c"db.sqlite", &mut dir)?;
    db.execute(
        c"CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, v TEXT); CREATE INDEX tk ON t(k)",
    )?;
    let text = format!("thread {t}: {}", "tekst van een rij ".repeat(5));
    let started = Instant::now();
    let mut done = 0;
    while done < load.rows {
        db.execute(c"BEGIN")?;
        for i in done..(done + BATCH).min(load.rows) {
            let mut s = db.prepare_cached(c"INSERT INTO t(k, v) VALUES(?1, ?2)")?;
            s.bind(1, Value::Integer(key(i)))?;
            s.bind(2, Value::Text(&text))?;
            assert!(!s.step()?);
        }
        db.execute(c"COMMIT")?;
        done = (done + BATCH).min(load.rows);
        if done % SIDE_EVERY == 0 {
            // Een tweede verbinding: een VFS erbij en eraf, een open en een
            // sluiten, terwijl de andere threads doorgaan.
            let mut other = engine.open_with(c"side.sqlite", &mut side)?;
            other.execute(
                c"CREATE TABLE IF NOT EXISTS s(n INTEGER); INSERT INTO s VALUES(random())",
            )?;
            let [n] = integers(&mut other, c"SELECT count(*) FROM s")?;
            assert_eq!(n, done / SIDE_EVERY);
        }
    }
    let inserts = started.elapsed();
    let sum: i64 = (0..load.rows).map(key).sum();
    let bytes = load.rows * i64::try_from(text.len())?;
    let started = Instant::now();
    for _ in 0..load.scans {
        let got = integers(&mut db, c"SELECT count(*), sum(k), sum(length(v)) FROM t")?;
        assert_eq!(got, [load.rows, sum, bytes]);
    }
    let scans = started.elapsed();
    integrity(&mut db)?;
    Ok(Took { inserts, scans })
}

fn run(name: &str, load: &Load) -> Fallible<Vec<Took>> {
    let _one_runtime = RUNTIME.lock().map_err(|_| "an earlier test failed")?;
    let root = scratch(name)?;
    let mut heap = vec![0_u64; HEAP_WORDS];
    let mut engine_dir = Dir::volatile(root.join("engine"))?;
    // SAFETY: De enige SQLite-runtime in dit proces (RUNTIME); geen thread is
    // in SQLite tijdens de start en de drop.
    let engine = unsafe { Engine::initialize_with(&mut heap, &mut engine_dir, 4096, load.mode) }?;
    let started = Instant::now();
    let took = if load.threads == 1 {
        // Zonder thread ertussen: dezelfde meting als op één core.
        vec![one(&engine, &root, 0, load)?]
    } else {
        thread::scope(|scope| {
            let threads: Vec<_> = (0..load.threads)
                .map(|t| {
                    let (engine, root) = (&engine, &root);
                    scope.spawn(move || one(engine, root, t, load))
                })
                .collect();
            threads
                .into_iter()
                .map(|t| t.join().map_err(|_| "a thread panicked")?)
                .collect::<Fallible<Vec<_>>>()
        })?
    };
    let wall = started.elapsed();
    // Elke database nog eens, nu vanaf deze thread en alleen-lezen.
    for t in 0..load.threads {
        let mut dir = Dir::volatile(root.join(format!("t{t}")))?;
        let mut db = engine.open_read_only_with(c"db.sqlite", &mut dir)?;
        let [n] = integers(&mut db, c"SELECT count(*) FROM t")?;
        assert_eq!(n, load.rows);
        integrity(&mut db)?;
    }
    drop(engine);
    std::fs::remove_dir_all(&root)?;
    for (t, took) in took.iter().enumerate() {
        println!(
            "{name}: thread {t}: {} inserts {} ms, {} scans {} ms",
            load.rows,
            took.inserts.as_millis(),
            load.scans,
            took.scans.as_millis()
        );
    }
    println!(
        "{name}: {} threads, wall {} ms",
        load.threads,
        wall.as_millis()
    );
    Ok(took)
}

/// De gewone toets: klein genoeg voor elke ronde.
#[test]
fn four_threads_share_one_engine() -> Fallible {
    let load = Load {
        mode: Threads::Many,
        threads: 4,
        rows: 20_000,
        scans: 20,
    };
    run("four", &load).map(drop)
}

/// De meting van 21-11-2026 (EasyFlor, `docs/gelijktijdigheid.md`): 4 threads,
/// elk 100.000 inserts en 200 scans, om de 5.000 rijen een tweede verbinding.
#[test]
#[ignore = "lang: draai op verzoek, drie keer, ook in release"]
fn four_threads_share_one_engine_long() -> Fallible {
    let load = Load {
        mode: Threads::Many,
        threads: 4,
        rows: 100_000,
        scans: 200,
    };
    run("four-long", &load).map(drop)
}

/// Hetzelfde werk op één thread, zonder mutexen (`Threads::One`) en met
/// (`Threads::Many`): wat de mutexen op één core kosten.
#[test]
#[ignore = "meting: draai op verzoek, in release"]
fn one_thread_timing() -> Fallible {
    for (name, mode) in [("one", Threads::One), ("one-many", Threads::Many)] {
        let load = Load {
            mode,
            threads: 1,
            rows: 100_000,
            scans: 200,
        };
        run(name, &load)?;
    }
    Ok(())
}

/// Een engine voor één core heeft geen mutexen: een tweede thread mag er geen
/// verbinding op openen, de thread van de start wel.
#[test]
fn one_core_engine_refuses_a_second_thread() -> Fallible {
    let _one_runtime = RUNTIME.lock().map_err(|_| "an earlier test failed")?;
    let root = scratch("refuse")?;
    let mut heap = vec![0_u64; HEAP_WORDS];
    let mut engine_dir = Dir::volatile(root.join("engine"))?;
    // SAFETY: De enige SQLite-runtime in dit proces (RUNTIME).
    let engine =
        unsafe { Engine::initialize_with(&mut heap, &mut engine_dir, 4096, Threads::One) }?;
    let refused = thread::scope(|scope| {
        let (engine, root) = (&engine, &root);
        scope
            .spawn(move || -> Fallible<Option<SqlError>> {
                let mut dir = Dir::volatile(root.join("other"))?;
                Ok(engine.open_with(c"db.sqlite", &mut dir).err())
            })
            .join()
            .map_err(|_| "a thread panicked")?
    })?;
    assert_eq!(refused, Some(SqlError::MISUSE));
    let mut dir = Dir::volatile(root.join("own"))?;
    let mut db = engine.open_with(c"db.sqlite", &mut dir)?;
    db.execute(c"CREATE TABLE t(x)")?;
    drop(db);
    drop(engine);
    std::fs::remove_dir_all(&root)?;
    Ok(())
}
