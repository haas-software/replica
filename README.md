# Replica

Native SQLite with page-level replication to S3, for `no_std` apps on
[HopOS](https://github.com/hop-os/HopOS). SQLite is linked as C and runs on a
Rust VFS, a fixed heap and rollback journals. No WASM, no POSIX file system,
no hidden executor or background thread.

**Licence:** Business Source License 1.1 (see [LICENSE](LICENSE)). Production
use needs a commercial licence. Each version becomes available under the GNU
Affero General Public License v3.0 or later four years after its publication.
The vendored SQLite sources are public domain.

## Status

**Version 4.1.1** backs up a local SQLite database to S3. The local file
is primary. A takeover may lose recent writes. Replica guarantees **one
active writer** and **a complete restore point from a single history**,
even when a request lands after the writer has lost its lease.

This patch bounds the S3 bill. Maintenance no longer reads the whole
generation every minute: the owner keeps what it knows in memory, a round
makes at most 128 store calls and only runs with work due, a failed round
backs off to 15 minutes, and a backlog drains in bounded rounds. The default
publish interval goes from 15 s to 60 s and KAM's lease term from 30 s to
5 minutes (a renewal every 50 s). A database that publishes every minute
makes about 320 data calls an hour (6,500 in 4.0.2 at 15 s), an idle one 3
(240), and a domain 72 lease calls (720). KAM "Numbers" has the budgets, and
the tests count the calls. The bucket format is unchanged.

A host passes the term itself (`ttl_ms`) and sets its own deadline per lease
call: keep that at `writer::CALL_MS` (10 s), not at a share of the term.
With a term of 5 minutes, a restart on the same node starts at once only
after a stop that expired the lease (once the jobs on the data lane at
close have run, within the app's grace: `Lanes::handing_back`). After a
crash, or a stop whose data lane did not drain in its grace, it waits out
the term, like another node.

One call changed for hosts that run maintenance themselves:
`Maintenance::run` takes `&mut self`, and `Replica::maintenance_finish` takes
the job back (`maintenance_finish(b, job, result)`). `Group` hosts change
nothing. `Report` steps of the maintenance now name where the round was
(`maintain-list`, `-audit`, `-merge`, `-prune`, `-generations`) and, when a
store call failed, the call, its key and what the store said
(`step=maintain-generations:directories_after:<prefix>:<reason>`; of a
refused request the reason is the operation, the key, the status and the S3
error code, never the body).

**A host that wraps a store implements three more `Store` methods**, which
have no default, so a wrapper without them does not compile: `list_batch`
(returns `Batch`, with `more` as the store says it), `directories_after` (a
page of generations in one request) and `requests` (the maintenance pays per
request really sent). A wrapper forwards all three, and `detail` too (that
one has a default; without it a failure line has no reason). A directory on
a host or a test store uses `object::whole_batch`,
`object::whole_directories_after` and `None`.

Generation cleanup starts once a day per database and then goes on round
after round, a page of 1,000 generations at a time from oldest to newest,
until it has passed them all. A transport error only costs that round; any
other failure ends that day's sweep. An expired generation of
22 objects costs about 23 calls, so 17,861 of them (easybase, 13 Dec 2026)
are some 410,000 calls: 53 hours of rounds, spread over the days on which
they expire. Complete generations stay for the retention (28 days).

After an invalidation (a write outside the VFS, a gap, damage in the store)
a fresh snapshot waits until 15 minutes after the start of the generation it
replaces (`Config::snapshot_wait`). `Group` reports that once as
`step=snapshot-held`. A flush does not wait (`Replica::capture_closing`),
and proven damage in the store skips the wait once. A fault that invalidates every publication makes at
most four generations an hour, not two a minute.

Until lean v3.3.1 is tagged, `Cargo.toml` patches `leans3` to a local
worktree (`max-keys` on every LIST page, `Client::list_first`). That section
is temporary and marked so.

4.0.2 prevented compaction from folding a previous writer's late commit
into a new writer's history, preserved large pending increments across
restarts and shared one flush deadline between local capture and waiting for
the pump.

[KAM.md](KAM.md) defines the scope, limits and rules for changes.

The library covers change tracking, snapshots and increments, the open rules,
restore, compaction, retention, generation cleanup, a restore-point catalogue
and offline fetch. On top of that: several databases under one lease
(`group`), store work on separate lanes next to the owner (`lanes`, on HopOS
`replica_hopos::lanes::Lanes::spawn`) and a read-only development copy refreshed in full at open
(`prepare::mirror`). Version 4 is not compatible with version 3 on one
tenant; see the notes in [docs/group.md](docs/group.md).

On HopOS, SQLite has real persistent file I/O through a parkable C stack
(`applib::stacktask`) and the confirmed barrier `sys::Client::sync`
(`OP_SYNC`). Replica is used by a HopOS application in production-like tests
against external S3.

Outside the scope by decision (KAM): parallel uploads of one capture, and
real-time replication to a standby, which is a separate future thing and
never part of the backup path. Not done: a RISC-V runtime test (see
[TODO.md](TODO.md)).

## Crates

| Crate | Responsibility |
| --- | --- |
| `replica-sqlite` | SQLite 3.53.4, C shim, safe connections/statements, fixed `memsys5` heap and VFS; transparent page compression (`compress`, `lz`, see [docs/compress.md](docs/compress.md)) |
| `replica-core` | Storage formats, tracking/dirty logs, local markers, capture, publication, the open rules (`prepare`), restore, compaction, retention and the writer lease (`writer`); several databases under one lease (`group`), lanes (`lanes`) and capture numbers (`publications`), see [docs/group.md](docs/group.md) |
| `replica-s3` | Object store adapter on Lean S3 (`leans3`): SigV4, bounded streaming and complete listings; one stream and byte gate per app (`Gate`) |
| `replica-hopos` | The async HopOS system client as SQLite storage via the private stack; `xSync` is `OP_SYNC`; the lanes of an owner (`lanes`, `Lanes::spawn`: the data lane and the lease task); S3 from an app slot (`s3`) |
| `replica-sqlite-smoke` | RAM SQLite as a real Hop job, two independent slots |
| `replica-sqlite-persist` | HopFS commit, cold restart, real capture/restore and cancellation of long-running SQL |
| `replica-sqlite-bench` | Benchmark kernel: the same steps on HopOS (`tools/qemu-bench.py`, or as a job on hardware) and on the host (`cargo run -p replica-sqlite-bench`, RAM), next to `tools/bench-host.sh` (SQLite's unix VFS); see [docs/bench.md](docs/bench.md) |

Storage formats: segments `SPINSEG1`, dirty logs `SPINDRT1`, manifest v2,
markers and object names. Compressed segments (`SPINSEG2`) are a per-owner
choice (`owner::Config::compress`); readers accept both.

## SQLite configuration

SQLite runs with one owner, `locking_mode=EXCLUSIVE`, `journal_mode=DELETE`
and **`synchronous=EXTRA`**: with DELETE journals the journal deletion must be
durable as well, and FULL alone was not enough in a cold HopFS test. In
EXCLUSIVE mode the journal stays open between transactions with a zeroed
header; it is deleted on close, with EXTRA's directory barrier. The VFS
reports HopFS' 4 KiB block as sector size and `SAFE_APPEND`, which saves one
journal sync per commit. Temporary files (sorter, temp B-trees above
`cache_size`) go through the VFS.

The heap the app lends is split: three eighths is the page cache
(`SQLITE_CONFIG_PAGECACHE`, each connection opens with `cache_size` on that
pool), the rest is `memsys5` for the sorter, statements and schema, with a
soft heap limit so the sorter spills and the cache gives pages back instead
of returning NOMEM. `replica-hopos` coalesces contiguous writes into one call
and reads ahead on sequential reads (64 KiB to 512 KiB) in sixteen windows,
one per stream, so the sorter merge reads contiguously per stream.

WAL is not supported: replication treats the database file as the single
source of truth (capture, dirty tracking, restore), and WAL would only expose
those pages at a checkpoint.

## Versions and pins

Pin Replica by tag. Versions 4.0.1 and 4.0.2 pin HopOS v3.3.2 and Lean v3.3.0; 4.0.3 pins HopOS v3.3.3 and Lean v3.3.1 (`max-keys`, `start-after`); 4.1.0 pins HopOS v3.3.4 (SMP for apps) and adds SQLite on several cores (`Threads::Many`, shared connections whose locks go to the storage); 4.1.1 hands the writer lease back at a stop once the data lane drained, instead of letting it run its term.

| Dependency | Crates | Pin |
| --- | --- | --- |
| HopOS (`hop-os/HopOS`) | `applib`, `sync` | `v3.3.4` |
| Lean (`haas-software/lean`) | `leans3`, `leans3http`, `leanhttp`, `leanhttps`, `leantls`, `leancrypto` (and `leannet` via applib) | `v3.3.1` |
| Hop (`hop-os/hop`) | `types`, `discovery` | `v3.2.1` |
| SQLite | vendored in `vendor/sqlite` | 3.53.4 |
| Rust | `rust-toolchain.toml` | 1.93.0 |

Lean uses the tag HopOS itself pins (HopOS v3.3.4 pins Lean v3.3.1): applib
brings `leannet`, and `TcpConn` must know the same `Dial` as leanhttp.
`tools/gate.sh` checks this table against the `Cargo.toml` files.

**The contract with Hop.** The writer lease is the lease object of
`hop-discovery` (format and CAS rules of Hop `v3.2.1`, with `hop-types` for
node and generation): one JSON object per namespace in the bucket, created
with `If-None-Match: *` and renewed with `If-Match: <etag>`. A Hop cluster and
Replica read each other's lease without translation; a Hop tag with a
different lease format means a new Replica version. Replica never deletes
the lease object. On a clean stop, once its data lane has drained, a writer
expires the lease with one conditional write. Otherwise the lease runs out.

## Build and test

Rust 1.93.0 is fixed in `rust-toolchain.toml` (with the
`aarch64-unknown-none-softfloat` and `riscv64gc-unknown-none-elf` targets).
You also need clang, llvm-ar and Python 3. The bare-metal ARM target needs
`-mgeneral-regs-only -mabi=aapcs-soft`, which Apple's clang does not support;
tested with Homebrew LLVM on macOS ARM64. The scripts find Homebrew LLVM in
`/opt/homebrew/opt/llvm`; elsewhere set `SQLITE_CC` and `SQLITE_AR`.

```sh
cargo test --workspace                          # host tests only
tools/gate.sh                                   # the full gate
QEMU=1 tools/gate.sh                            # plus the RAM probe under QEMU
python3 tools/qemu-persist.py                   # HopFS persistence under QEMU
REPLICA_BENCH_MIB=64 python3 tools/qemu-bench.py
REPLICA_BENCH_MIB=64 cargo run --release -p replica-sqlite-bench   # host, RAM
tools/bench-host.sh 64                          # host, SQLite's unix VFS
```

`tools/gate.sh` checks the vendored SQLite source hashes and the pins table
above, then runs `cargo fmt --check`, strict clippy, the host tests, and
release builds plus clippy of all crates for ARM64 and RISC-V. With `QEMU=1`
it also runs `tools/qemu-smoke.py`: the RAM probe in two slots under the
pinned HopOS. The apps build for RISC-V; they have only been run under
ARM64 QEMU.

The QEMU scripts build against the pinned HopOS tag and take the QEMU runner
and the hard-stop test (`tools/qemu-test-sync.py`) from that same SDK
checkout. They need Hop as a checkout (`HOP_DIR`, default `../hop/hop`) and
expect the default `target/` directory. Evidence of `tools/qemu-persist.py`
lands in `out/persist/`:

- `boot-0.log` and `boot-1.log`: commit/rollback, 1,000 rows and
  `integrity_check`; QEMU is killed hard between the two boots.
- Both boots: `REPLICA_PIPELINE_OK` and `REPLICA_OWNER_OK` (the complete
  `owner::Replica` chain on HopFS: prepare, dirty logs, sync, maintenance,
  restore-point catalogue and verified fetch into a second database) and
  `REPLICA_SQLITE_CANCEL_OK` (cancelling a long SQL query via the progress
  callback, then reopening on the same heap).
- Second boot: `REPLICA_PIPELINE_REPAIR_OK` (the deliberately volatile test
  bucket is empty; the owner rebuilds it from the local database) and
  `REPLICA_RESTORED_COLD_OK` (the restored database survives the restart).
- `checks.json` records these checks. The bucket of this test is in RAM; it
  does not prove external S3 persistence.

## Integration

The caller owns storage, object store, clock/entropy and one SQLite runtime.
The app must provide a reliable UTC clock and entropy source; the
deterministic test environment is not a production entropy provider.
`owner::Replica` is one database: open, VFS, capture, acknowledge and
maintenance. The host runs the lease task, pump and rest moments from its
own executor. Opening can read the store. Rest moments only do local work.
Proven archive damage schedules a new snapshot from the local database;
transport errors are retries. `core/tests/owner.rs` and
`core/tests/open_rules.rs` test this with real SQLite.

There is exactly one writer per namespace. It holds the Hop lease
(`discovery`) as an object in the bucket, for example `prefix/domain/lease`.
Every claim and renewal is a conditional PUT (`If-None-Match: *`,
`If-Match: <etag>`); the backend must honour those conditions. The S3 lease
handles quoted ETags and ghost objects of some providers the way Hop does.

1. **Claim.** `writer::claim(b, &mut s3.lease(key, ttl_ms), node, ttl_ms, now,
   mono)` (the wall clock for `expires_at`, the monotonic clock for the write
   deadline) returns `Role::Writer(Lease)` or `Role::Reader`; an unreachable store is an
   error, not a role. A reader opens SQLite with `Engine::open_read_only` on
   storage of its own that refuses writes. A claim over an expired lease
   raises the generation, so the fencing token never repeats.

   **The lease task.** The `Lease` belongs to one task of the host. It calls
   `Lease::renew` every `Lease::every_ms()` (a sixth of the TTL) with a store
   call that may take at most `writer::CALL_MS` (10 s), and does nothing else. Everyone else
   reads the `Right` (`Lease::right()`), which carries one value, the `Phase`:
   `Valid(until)`, `Unconfirmed` (past the write deadline and the store did
   not answer: nothing new begins, the task keeps renewing, and a renewal that
   lands makes it `Valid` again with the same token) or `Lost` (the store
   names another holder, or the owner closed; final).

   **Write deadline and call budget.** A writer writes until two thirds of the
   TTL after its last confirmed renewal; another node takes over only after
   the full TTL. The VFS checks at the start of a transaction (one in flight
   finishes locally); the pump and maintenance check right before every PUT
   and DELETE, so the PUT itself must fit in the remaining third: **the budget
   of one store call (connect, TLS, upload, response) is less than TTL/3 minus
   the clock skew between nodes**. A call that takes longer anyway can land
   after a takeover; that is what fencing is for.

   **Fencing in the store.** Every manifest carries its writer's fencing token
   (`lease_generation`). Two raw manifests on one sequence are never
   `Corrupt`: `object::layout` keeps the highest token, then the latest `at`.
   Fixed keys (snapshot, windows) use `Store::put_new` (`If-None-Match: *`);
   if the key already exists with a higher token, that is `LeaseLost`.
   Maintenance reads the lease in the store before the first DELETE of every
   round of at most 128 calls
   (`Maintenance::run(b, store, |s| s.lease(key, ttl).read())`); if it no
   longer belongs to this writer, the round stops. If an old writer still
   moved `current` to its generation, the holder's hourly audit moves it back.

2. **Open, never in a request.** `writer::take_over(volume, &lease)` says
   whether this life follows the previous life of the volume: the local token
   (the file `replica-token`) matches both the generation and the owner suffix
   of the lease found at claim.

   - It follows: `Replica::open_local` (or `Group::open_local`), without one
     store call. The local file is the truth; an increment that was on its
     way is sent again with the same key and bytes, an interrupted snapshot
     starts fresh. `open_local` is for a file that is complete locally; it
     never creates a file. A file the bucket does not have either is begun
     with `Replica::create` (`Group::create`).
   - Otherwise: `Replica::prepare` (`prepare::reconcile`) in an open job. The
     callback verifies a scratch restore with real SQLite
     `PRAGMA integrity_check`. Five rules:
     1. no local file or marker: restore if the store has data, else bootstrap;
     2. the tip of the store is our confirmed manifest: continue;
     3. the tip is our pending manifest: acknowledge and continue;
     4. the store is empty, damaged, or behind us in our own generation: a new
        snapshot from the local database;
     5. otherwise the store wins: restore. What the local copy had and the
        store did not is dropped (`Settled::Restore { replaces }`,
        `Report::restored` in a group); the host logs one line.

   No outcome keeps a database closed. `prepare::settle` (`Group::settle`)
   applies the rules without the restore and without opening, for a host
   that restores in steps (`prepare::Restoring`, then `prepare::install`, in
   the same life). A restore always goes to a scratch file beside the
   database; the install checks it and renames it over the database
   (`Storage::rename`: one step, also over a power cut, so a restore is
   written once locally). After a takeover
   that does not follow, the local token stays as it was until the host calls
   `writer::settled(volume, &right)`, once every local file passed `prepare`
   or `settle`: a life that ends before that leaves the volume to be compared
   again.

3. **SQL.** Use `Replica::vfs(&mut storage)` (or `Tracker::vfs`). Initialise
   the engine with a borrowed, aligned `u64` heap:

   ```rust,ignore
   let mut vfs = replica.vfs(&mut storage)?;
   // SAFETY: the boot owner guarantees one global SQLite runtime, no re-entry.
   let mut engine = unsafe { Engine::initialize(&mut heap, &mut vfs) }?;
   let mut db = engine.open(c"replica.db")?;
   db.execute(c"CREATE TABLE IF NOT EXISTS item(id INTEGER PRIMARY KEY, title TEXT)")?;
   ```

4. **Capture** (`Replica::capture`, at rest: no running statement, no open
   transaction): the image goes to one reusable local spool and the intent is
   made durable; the manifest key and bytes are fixed from here. Local only.
5. **Send** (`Publication::send`, on the pump, not at rest): segments,
   manifest, and `current` for a snapshot. Retries reuse the same keys and
   bytes. A following restart replays a pending increment from disk. An
   interrupted snapshot starts fresh.
6. **Acknowledge** (`Replica::acknowledge`, at rest): the marker moves to the
   new sequence. Writes after the capture stay dirty for the next one.
   Maintenance (compaction, retention, generations) is a separate job:
   `Replica::maintenance_begin`, `Maintenance::run`,
   `Replica::maintenance_finish(b, job, result)`, at most once per minute,
   only with work due, at most 128 store calls a round. The job carries what
   the owner knows of its generation and hands it back. A raw commit above
   the confirmed sequence when the owner first lists its generation stops
   compaction with `Gap` and schedules a fresh snapshot.
7. **Close.** Close SQL, give the pump a moment (`Group::flush` says honestly
   what is not published), then `Replica::close` / `Group::close`: the right
   is revoked locally, also for jobs still on a lane. Nothing is released
   or deleted. Once every job that ran or waited on the data lane at that
   moment has run (no PUT of this writer can be in flight any more), the
   lease task writes the lease once more with `expires_at = now`
   (`Lanes::revoked`, `Lease::expire`) and the next holder claims at once; a
   stopping app waits for that within its grace (`Lanes::handing_back`).
   When the app ends first, the lease runs out, and the next holder claims
   at most one TTL later.
   What was not published stays durable locally for the next life of this
   volume; another node gets the previous restore point.

`apps/sqlite-persist/src/pipeline.rs` shows the complete chain on HopOS;
`core/tests/replication.rs` does the same with native SQLite and fault
injection.

### Many databases, one engine

An app with a database per tenant initialises one engine and opens a
connection per database with `Engine::open_with(path, &mut backend)`
(`open_read_only_with` for a reader): the engine shared, the storage of that
connection exclusive, each with its own VFS `replica-<n>` in the C shim. Each
connection may park on its own `applib::stacktask` while others run SQL; the
safety argument is in the module docs of `replica-sqlite`, the test in
`hopos/tests/interleave.rs`.

The owner is separate from the VFS: `Replica::tracker()` gives the SQL side
(`Tracker::vfs(&mut storage)`) and the `Replica` stays with the sync task.
While the connection is open, `capture`/`acknowledge`/`maintenance_*` only
run while the SQL side is at rest (no running statement, no open
transaction); `Publication::send` and `Maintenance::run` may always run.
Violating the protocol gives `Error::Busy` (owner) or `SQLITE_BUSY` (VFS),
never a half change. See the module docs of `owner` and
`core/tests/owner_split.rs`. `Replica::has_changes` says without I/O whether
there is anything to publish. `Vfs::into_storage` returns the storage after
the connection.

### Several databases per domain

`group::Group` replicates the databases of one domain, each as its own
namespace, under one writer lease. The group only reads the `Right` of the
lease task. At rest (`Group::rest`, local work only) the owner takes the
image and records the intent; the pump on the data lane (`lanes::Offload`)
sends the data. A later rest moment acknowledges it. Each database has its
own interval (60 s by default), publish backoff and maintenance backoff. `Group::phase` tells the host whether writes must
wait (`Unconfirmed`) or the lease is lost.

When the volume token matches at takeover, use `Group::open_local` directly
for complete local files. Otherwise run `Group::settle` first and complete
any required restore before opening. `Group::flush` shares a 1.5 s deadline
across local capture and waiting for the pump. An active local step can
finish. The result names files with unpublished changes.

The owner numbers its captures (`Replica::begun`,
`Synced::capture`, shared through `publications`), so a host knows which
writes are in the store. Not atomic across databases. See
[docs/group.md](docs/group.md).

On HopOS, `replica_hopos::lanes::Lanes::spawn` starts the two lanes on their
own stacks (`Stacks`: lease lane 2 MiB, data lane sized by the host);
the lease lane is the lease task (`Lanes::keep`, `Lanes::keep_lease`) and
`Lanes::owner` gives the `Offload` for the group.

S3 from an app slot: `replica_hopos::s3::store(&endpoint, Wait(s))` is a
`replica_s3::S3` over `leans3http::Http` over Lean's `WebDial` over
`applib::tcp::Dialer`, with `MOZILLA_ROOTS`, the app's wall clock and an
`applib::rand::Rng` per connection; `store.lease(key, ttl)` is the Hop lease
on top. On
the host (feature `std`): `replica_sqlite::host::Dir` (files, `fsync`,
directory barrier) and `replica_core::host::{Dir, DirLease}` (object store
and lease in a directory).

## Limits

All allocations for buffers and metadata are fallible and explicitly bounded.
Snapshot page numbers are enumerated per segment; they need no vector for the
whole database. The local spool must hold the captured data, and a restore
also needs room for a complete scratch database beside the one it replaces
(the install is a rename, so not for a third copy).

A snapshot spans local rest moments. SQL can run between steps, and the
owner rereads any pages changed in the meantime. An increment takes one
rest moment. Restore and compaction fetch segments in concurrent rounds within `Store::parallel`
(count and bytes). `S3::new` takes a function that opens one connection and
the app's `Gate` (`replica_hopos::s3::GATE`): one gate for the streams and
bytes of all stores' rounds together. A store opens up to 16 connections,
only when a round needs them and as many as the gate allows; at roughly
10 MB/s per stream that gave 40 to 69 MB/s. `S3::streams` sets another limit
per store. The extra connections are dropped at the first call that is not a
round (PUT, GET, LIST, DELETE) or at `S3::rest`, not on a timer; the lease
bypasses the gate. Uploads of one capture are sequential. A normal acknowledgement
keeps pages rewritten since capture dirty. Replaying a pending increment
after restart keeps the entire dirty set because the original capture is
no longer in memory.

The S3 adapter is tested with, among others, a 5 MiB response, aborted
bodies, 403/404, incomplete listings and cancellation. The repository's own
tests use in-memory and directory stores. Physical power loss and a RISC-V
runtime are not tested. The backend must provide strong GET/LIST consistency
and atomic PUT.

More: [KAM.md](KAM.md) (normative scope), [docs/port.md](docs/port.md) (contracts per module and the HopOS
storage path), [docs/group.md](docs/group.md), [docs/compress.md](docs/compress.md),
[docs/bench.md](docs/bench.md). The docs are in Dutch.

## Licence

Replica's own code is licensed under the Business Source License 1.1; see
[LICENSE](LICENSE). There is no Additional Use Grant: non-production use is
free, production use needs a commercial licence from the licensor. Each
version converts to the GNU Affero General Public License v3.0 or later
(AGPL-3.0-or-later) four years after that version is published.

SQLite is public domain and not part of the licensed work; its source
provenance and hashes are in `vendor/sqlite/SOURCE.json`.
