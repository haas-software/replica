# KAM — Replica v4 backup profile

This document defines the scope of Replica 4 across all four crates, apps
and tools. The rules of the lease and of opening stand here and nowhere
else; the README and the other docs point to them.

## Two guarantees

1. **One active writer.** One store lease per domain. An instance that
   cannot confirm its lease stops accepting new writes at its deadline.
2. **A restorable previous backup.** After a failed or interrupted backup,
   even if an old PUT lands later, an empty node can open a complete restore
   point from a single history.

SQLite on the local volume is primary. A running instance preserves its
acknowledged writes. A takeover can lose recent writes. No request waits on
S3. Replication to a live standby is outside this library.

**KEEP** means a measured consumer depends on it and a defect blocks release.
**ADAPT** narrows a need to the boundary stated here. **MURDER** removes the
feature and its state. Reject input that requires it explicitly.

## Consumers

| Consumer | Where | Uses |
|---|---|---|
| EasyFlor / EasySupport server and easybase | `kernel/tenant` (`replicated.rs`), `kernel/service` (HopOS), `kernel/s3host` | `group::Group` (several files, one lease), `writer` (claim, `Lease`, `Right`, `take_over`, `settled`), `lanes`, `publications`, `settle` / `open_local` / `create`, the restore in steps (`prepare::Restoring`, `prepare::install`), `prepare::mirror` (read mode), `host::{Dir, DirLease}`, `replica-s3` with the app `Gate`, `replica-hopos` (`Wait`, `s3`, `lanes`; its files have an actor of their own, not `Files`), `replica-sqlite` with compression, `initialize_paged`, cached statements, read-only connections |
| seeder (`tools/seeds3` in the server repo for `seed-s3`, `inspect-s3`, `restore-bench`) | host with `std` | `owner::Replica` on a host directory to write a tenant in replica's format, `object::layout`, `manifest` to inspect, a restore to measure |
| haasbase | `hb-tenants`, `hb-platform` | one database per tenant on `owner::Replica`, the writer lease, maintenance, `archive::points_at` and `archive::fetch` (the restore-point list and a no-lease reader), `host::{Dir, DirLease}`, `replica-hopos` `Files` and `s3` |
| haasdrive | `hd-store` | two databases on `owner::Replica` under one lease, `replica-s3` and `object::Store` as its blob store (`get_all`, `list`, `delete`), `hash`, `replica-hopos` `Files` and `s3` |
| Spin | `crates/hopos`, `crates/host` | one database on `owner::Replica`, the writer lease, maintenance with `Schedule::parse`, `archive::points_at` and `archive::fetch`, `replica-hopos` `Files`, `Publication::stats` in its log, the RISC-V build |
| this repository | `apps/sqlite-persist`, `apps/sqlite-smoke`, `apps/sqlite-bench`, `tools/` | the gate, the HopFS persistence proof and the benchmark |

A consumer that wraps the S3 store forwards every `Store` method.
`list_batch`, `directories_after` and `requests` have no default: a wrapper
without them does not compile. `detail` has one; without it the log line of
a failure has no reason. A directory on a host or a test store takes
`object::whole_batch` and `object::whole_directories_after`.

The needs of pre-v4 consumers count. They port to the v4 API. Never run
v3 and v4 on one tenant. A v3 writer can delete the lease and reset its token.

## KEEP and ADAPT

### Writer

- `writer::claim` reads the Hop lease and uses a conditional PUT. The result
  is a writer with a `Lease`, a reader, or an error if the store is
  unreachable. Claiming an expired lease always raises the token.
- One host task owns the lease, its connections and its timer. It renews
  conditionally on the last handle. On 412 it reads once. The same owner
  and generation recover the handle. Another owner or generation means
  `Lost`, permanently. A renewal the store did not confirm is tried again
  on the next tick. One call on the lease takes at most 10 s
  (`writer::CALL_MS`), whatever the term. Log one line per outage.
- Everybody else reads the `Right`, which carries one `Phase`. The write
  deadline uses monotonic time; wall time only sets the expiry in the store.
  - `Valid(until)`: write until 2/3 of the term after the last confirmed
    renewal.
  - `Unconfirmed`: past that deadline without an answer of the store. No
    transaction, PUT or DELETE begins. A conditional renewal that still
    succeeds restores `Valid` with the same token, even after expiry.
  - `Lost`: the store names another holder, or the owner closed. Permanent.
- The VFS checks the right at the first journal write. A transaction already
  in progress may commit or roll back locally. The pump and maintenance
  check before every PUT and DELETE. That deadline is the only fence of a
  DELETE: maintenance does not read the lease in the store as well (22 Dec
  2026, Derek). A call must therefore fit its budget ("Numbers"), and the
  monotonic clock must keep running while an instance is paused.
- On close revoke locally. Once every job that ran or waited on the data
  lane at that moment has run, the lease task tries one conditional expiry
  with the same token (`Lanes::revoked`, `Lease::expire`). A stopping app
  waits for that within its grace (`Lanes::handing_back`). When it ends
  first, or the write fails, the lease runs out. Never delete the lease.
- Raw manifests carry the token. Two on one sequence are never `Corrupt`:
  the highest token wins, then the latest `at`. A fixed key (snapshot,
  window) that exists with a higher token is `LeaseLost`.

### Open and restore

Run open and restore jobs outside requests. `writer::take_over` compares the
volume's `replica-token` with the lease found at claim, including the owner
suffix. A match advances the token immediately and allows `open_local` on
complete files without a store call. A missing or interrupted file still
needs the store. Use `create` only for a file known to be absent on both
sides. Attach year files on demand.

Without a match, call `settled` only after every local file has passed
`settle` or a restore. Apply the five rules of `prepare::reconcile` per file.

1. Missing file or marker — restore if the store has data, otherwise
   bootstrap. Only explicit `adopt_local` allows an unmarked local file to
   replace a backup (seeder and Spin).
2. The tip matches our confirmed manifest — continue.
3. The tip matches our pending manifest — acknowledge and continue.
4. Empty store, proven damage or a store behind us in our generation —
   take a fresh snapshot from local.
5. Otherwise restore from the store. Report the replacement once through
   `Settled::Restore` or `Report::restored`. Unpublished local writes are lost.

I/O failures are retried. They never authorize an empty bootstrap.
An explicit change of destination starts a fresh snapshot.

Use one restore implementation. `restore::Restore` writes to scratch in
bounded rounds. `prepare::Restoring` adds a marker seal. `restore::stage`
runs the same steps in one call for the mirror and catalogue. Every part is
checked against its hash in the manifest before its pages are written, and
every page must be accounted for. `prepare::install` then hands the scratch
file to a callback of the host, which may run SQLite's
`PRAGMA integrity_check`. EasyFlor no longer does (22 Dec 2026, Derek): it
read a whole database back to prove the same bytes. For a writer, install
under the lease that began the restore. Discard unfinished restores on close
and start from the current tip on the next open.

Install under a durable intent. Remove the old marker and rollback journal,
rename the verified file over the destination, write the new marker if
needed, then clear the intent. One durable rename avoids writing a large
database twice. Use directory fsync on the host and OP_RENAME plus sync
on HopFS (kernel 3.3.1 or later). Test interruption at every local change.

### Publish

- A host can split SQL and sync tasks with `Tracker`. At rest means no
  statement, open transaction or hot journal. Violating the borrowing
  protocol returns `Busy` or `SQLITE_BUSY`.
- Invalidate the clean marker before a write. Make the dirty log durable
  before database sync. A detected foreign write or proven archive damage
  schedules a snapshot. Preserve the last confirmed publication in
  `previous` on restart.
- At rest `Replica::capture` writes one local spool and records the intent
  before the first PUT. A stepped snapshot follows growth, rereads pages
  changed between steps and rejects missing coverage with `Gap`. SQLite
  can grow the file without writing every new page.
- On the data lane `Publication::send` uploads parts sequentially, then
  the manifest, then `current` for snapshots only. Fixed manifest keys use
  `put_new`. A higher existing token means `LeaseLost`. Transport failures
  retry the same key and bytes, continuing after confirmed parts.
- When the volume retains ownership, a restart captures the pages of an
  interrupted increment again (they are still dirty), under the same sequence
  and a higher token: if the old manifest did land, the new one wins. There
  is no resend record (22 Dec 2026, Derek; a `.replica-pending` of an older
  version is ignored). A snapshot interrupted by a restart starts fresh.
- A fresh snapshot after an invalidation waits until 15 minutes after the
  start of the generation it replaces, complete or not (the marker keeps
  that start across a restart). The previous generation stays the
  restore point. The first snapshot and the renewal by age do not wait.
  Neither does the capture of a flush: a clean close publishes what it has.
  Proven damage in the store (`Corrupt`, `Gap`) waits too (22 Dec 2026,
  Derek). A held snapshot is not a synced turn.
- At rest `Replica::acknowledge` advances the marker. Pages rewritten
  since capture stay dirty.
- For duplicate raw sequences choose the highest lease token, then the
  latest `at`. End the chain before a lower nonzero token with no later
  timestamp. Legacy token resets with advancing time remain readable.
  Token zero predates fencing.

### Maintenance

Run compaction, retention and generation cleanup as a separate job on the
data lane. Preserve `Schedule::parse` for Spin.

**A round costs what there is to do, not what is stored.** The owner keeps
what it knows of its generation in memory (`maintenance::Known`): every
manifest key, and the manifests it published or fetched. It lists the keys
once per life (one LIST when they fit one page), adds its own publications,
merges and prunes, and fetches a manifest only when a window needs it. The
job carries this to the data lane and hands it back, also after a failure,
with the work done so far. A database with nothing due starts no round.

**One budget.** Every store call of a round counts: each LIST page, GET, PUT
and DELETE. A round stops at the budget and the next one
continues. A backlog is read oldest first, a page of keys at a time, and
drains in bounded rounds. A window whose merge alone exceeds the budget runs
alone in its round and later rounds repay it. A failed round keeps its
progress and the next round waits longer. Publishing has its own backoff and
is not held up.

**The tip.** When the owner first lists a generation, no raw commit may be
above its confirmed sequence, and a later listing (a backlog is read in
steps) takes nothing above that sequence. A higher one could be a late PUT from the
previous writer. Compacting it could hide the holder's next commit and mix
two histories even with a passing SQLite integrity check. On mismatch, return
`Gap` before any PUT or DELETE and schedule a new local snapshot
(`core/tests/late_put.rs`). After that the owner compacts only manifests it
listed at or below that sequence or published itself, so a later stray never
enters a window. Windows are made oldest first and new commits fall after
the frontier, so a raw commit older than the newest window is waste: it is
never merged, and it is pruned when a window covers its sequence.

**The audit.** Once an hour, and two minutes into a life, the round reads
what a restore opens first: `current`, the snapshot, and the manifest that
ends on the confirmed sequence. A missing or different one is `Corrupt` or
`Gap` and schedules a new snapshot. A `current` that an older writer moved
is put back. A `current` that cannot be proven is that round's error, once
an hour: merging and pruning go on, generation cleanup waits.

**The store says when a listing is complete.** A page may be shorter than
asked while there is more, so nothing is inferred from a count
(`Batch::more`). A window never replaces an existing window with other
sequences: that is `State`, the owner forgets what it knew and lists again.

Read back the replacement before pruning. Remove visibility before data.
For expired generations delete the snapshot manifest, other metadata, then
data. Preserve the generation named by `current` and everything inside the
retention. A generation cleanup starts once a day per database (the owner
keeps its progress across generations and invalidations) and then continues
round after round inside the round budget, a page of 1,000 generations at a
time, oldest first, until it has passed them all, however many there are.
A transport error is that round's error: the next round continues where
this one was, on the ordinary backoff. Any other failure ends the sweep, and
the next one starts a day later. An empty page that says there is more, or
a page that does not advance past its start, is an error, never "done". A
generation without a snapshot that is older than a day goes too; that check
costs a call, at most 64 a day, and continues the next day after the
youngest generation that had its snapshot. A failed round
reports the step, the store call, its key and what the store said
(`Store::detail`). A manifest whose parts do not fit the budget
stays hidden in memory until its parts are gone.

A late `current` PUT can temporarily expose an older complete snapshot,
hiding newer publications until the holder's audit moves it back.
This can happen after a timeout even when the data lane is idle at close.
This loss is accepted. Combining writes from separate histories is forbidden.

### Group and readers

- `Group` serves several independent namespaces under one lease. Each
  database has its own interval, publish backoff and maintenance backoff.
  No cross-file atomicity.
  `rest` does local work only. Report retry, failure, publication and
  replacement per file. `flush` shares a deadline between capture and
  waiting, returning the names still unpublished. Their changes remain
  durable locally. A running local step can finish.
- Wait for `Publications::count` to exceed the `begun` value observed after
  the write. A previous capture landing cannot confirm that write. Keep
  `hold` only for the server's year-file drill and `Synced::expired_objects`
  for Spin's maintenance log.
- **KEEP the mirror.** `prepare::mirror` restores a development copy of
  production in full at open, without a lease, marker or writes to the
  store. The host uses `open_read_only` or `open_read_only_with`. The copy
  stays at that restore point until the next open.
- `archive::points_at` lists up to 4,096 points. `archive::fetch` requires
  a separate offline destination and refuses the live database and its
  sidecars.

### Platform

- SQLite 3.53.4 with a Rust VFS, one owner, one engine for many
  databases, a fixed heap, compression, cached statements, read-only
  connections and cancellation. Use EXCLUSIVE, DELETE and synchronous=EXTRA.
  The database file is the sole source for capture.
- A connection stays on one core. The engine start chooses
  `Threads::One` (no mutexes, one core, the default) or `Threads::Many`:
  several cores share the engine, SQLite's mutexes as spinlocks. No task parks
  while holding one; `docs/port.md` has the proof per mutex and
  `sqlite/src/held.rs` and `sqlite/tests/cores.rs` test it. EasyFlor
  measured the need on 21 Nov 2026 (4 threads on one engine: SIGSEGV
  without the mutexes).
- S3 requires strong GET/LIST consistency, atomic PUT and enforced
  conditions. Keep complete listings (maintenance reads one page of keys
  with `list_batch`) and bounded GET rounds under the app Gate. One attempt
  per call, except on a connection that turns out closed: `leanhttp` sends a
  GET once more on a new one, the adapter a PUT or DELETE that failed within
  a second (`once_more`). Drop extra connections on the first non-round
  call. The lease bypasses the Gate and handles
  quoted ETags and ghost objects.
- HopOS uses one async storage path with `Wait`, OP_SYNC, coalesced writes
  and read-ahead: `Files` for haasbase, haasdrive and Spin; EasyFlor has an
  actor of its own over the same calls. The host runs the lease and data
  lanes, provides reliable UTC and monotonic clocks, supplies real entropy
  and enforces the call budgets.
- `tools/gate.sh` gates releases. Keep smoke, persistence and benchmark
  tools. RISC-V is build-only. Seed through the owner.

## Numbers

| Number | Value | Reason |
|---|---|---|
| Lease TTL | 5 min (minimum 15 s) | 72 lease calls an hour per domain instead of 720 (Derek, 13 Dec 2026). It bounds the takeover delay when expiry is needed: another node, and the same node after a stop that could not expire the lease (a crash, or work still on the data lane), wait out the term, up to 5 min. That wait is accepted and there is no reclaim (Derek, 13 Dec 2026). The minimum allows a renewal and a slow read |
| Renew interval | TTL/6 = 50 s, also after a failed renewal | three chances inside the write window before writes stop: at 50, 100 and 150 s when the store refuses at once, at 50, 110 and 170 s when every call hangs its full 10 s. The quick retries (1 s, doubling) only moved that last chance to 163 and 173 s, and went (22 Dec 2026, Derek) |
| Lease call budget | 10 s (`writer::CALL_MS`), not a share of the term | a call that hangs costs one of the three chances, never the lease. A term of minutes must not make a hanging call wait minutes |
| Write window | 2/3 TTL = 200 s after the last confirmed renewal | the last third absorbs clock skew and a slow store before another node may claim |
| Data call budget | under TTL/3 (100 s) minus clock skew | leaves time for a PUT to land before takeover |
| Publish interval | 60 s per database | target cadence (Derek, 13 Dec 2026: a quarter of the calls), with no bound on lost writes during an outage |
| Publish backoff | 1 s doubling, at most the publish interval (60 s) and at most TTL/2, per database | a failing store costs no more attempts than a working one, and is retried within one lease term |
| Flush | 1.5 s (`SETTLE_MS`) | a stop on HopOS has 2.5 s |
| Maintenance round | at most once a minute per database, only with work due, at most 128 store calls (`maintenance::ROUND_CALLS`) | a quarter of 60 single-part commits fits (a publication every 15 s; 15 at the default), so does the generation listing (5 pages). Bounds a database at 128 calls a minute whatever its backlog. The round pays per request the store really sent (`Store::requests`: every LIST page, every retry) |
| Maintenance backoff | 1 min doubling, at most 15 min, per database | a step that keeps failing costs four rounds an hour. 15 min is the finest window |
| Audit | every hour, and 2 min after the first of a life: `current`, the snapshot, the tip (3 GETs) | bounds how long a store that fell back goes unnoticed under a running owner. A late PUT of the previous writer has landed after 2 min |
| Generation cleanup | starts once a day per database, then every round until done, inside the round budget; a transport error costs one round (backoff), any other failure a day. About 23 calls for an expired generation of 22 objects. At most 64 snapshot checks a day, continuing after the last proven one | generations live 28 d. 17,861 generations (easybase, 13 Dec 2026) are about 410,000 calls, 53 h of rounds: one 5xx must not stop that for a day |
| New generation after an invalidation | at the earliest 15 min after the start of the one it replaces (`owner::SNAPSHOT_S`, `Config::snapshot_wait` 0 to 86,400 s). Not for a flush | a fault that invalidates every publication wrote a full snapshot every half minute: over 2,500 generations a day on 10 to 12 Dec 2026. Now at most 96. A clean stop inside the wait would lose what 4.0.2 published |
| Manifests in memory | at most 4,096 per database (`maintenance::KNOWN`) | 68 h of publications. Above it the owner forgets and lists again |
| Data calls per hour, per database | steady (a publication every 60 s): at most 400. Idle: at most 3 (16 in the first hour of a life). Store failing every call: at most 150. Draining a backlog: at most 7,680 | steady is 5 per publication of one part (part and manifest PUT, one GET to merge, two DELETEs) plus the windows: 321 measured. At 15 s it was 1,277, against 6,478 in v4.0.2. Idle is the audit: 240 in v4.0.2. Failing is 2 calls per attempt every 60 s: 15 measured in 10 min. A maintenance step that keeps failing: 201 an hour and flat; v4.0.2 went from 12,658 to 42,058 in the third hour. A backlog is 128 a minute. `core/tests/group.rs` and `core/tests/maintenance.rs` count them |
| Lease calls per hour, per domain | 72, also against a dead store | one renewal per interval on the lease lane |
| Retention | 15 min for 2 h, 1 h for 24 h, 24 h for 7 d, generations 28 d | the default schedule |
| Generation | 7 d generation age at capture | the snapshot is read in steps over rest moments (`owner::STEP_MS` = 25 ms before the next 4 MiB segment starts). On 12 Dec 2026 a 3 GiB snapshot on an M4 Pro took 42 ms per step on average and 62 ms at most. A single capture blocked the owner for 19.6 s. Since 22 Dec 2026 a compressed database gives its pages as they are stored: 1.5 instead of 17.6 ms of work per step of 4 MiB (M4 Pro). A database of 35 GB (2.2 million pages of 16 KB) is 8,400 steps, so over two hours at one step per quiet moment and one quiet moment a second. Nothing of it is published meanwhile, and an app that stops before the snapshot is out starts it over |
| Manifest | 16 MiB, at most 32,768 parts | bounds what a restore reads per manifest |
| Segment | 4 MiB of pages | the part size of the stream measurements |
| Streams | 4 per app, 16 MiB together: the `Gate`, the only limit (no limit per store or per restore since 22 Dec 2026, Derek). A restore takes what is free; one beside it always keeps its own connection, one part at a time. A store keeps its streams between rounds, so a host whose next restore step may run on another store calls `Store::rest` on the one that is left | measured 05-10-2026 (1: 10.6, 8: 53, 16: 69 MB/s) and 21-11-2026 (4, 8 and 16 equal under load, smallest within 20 %) |

A number changes only with its reason.

## MURDER

- Lease deletion, token reset, reclaim, shared renewal and a second registry
  lease. They can produce competing claims or reuse a token.
- Inline publishing or maintenance, shadow capture, uncertain-manifest
  resolution and snapshot resume from listings. Reading the whole
  generation every maintenance round: it cost a GET per manifest per minute. Keep a single publish
  path with immutable retries and no S3 calls during rest. Only the data
  lane compacts windows after the owner has persisted their time boundary.
- Manual conflict states, dropped-page counts, direct restore, a second
  install mode and incremental follow. A new restore always starts from
  a complete point.
- WAL, shared cache, inter-owner locks, a second storage path, multipart
  upload, parallel upload, connection timers, conditional `current` updates
  and a second format writer. The host uses the S3 adapter directly.
  The Hop `store_*` path and a separate lease dial stay out.
- Second lines of defence, removed on 22 Dec 2026 (Derek: one line per
  danger): the resend record, the GET after a failed manifest or `current`
  PUT, the witness page, the second hash of a segment, the lease GET before
  DELETEs, the exception to the 15 minute wait, the quick lease retries, and
  limits on parallel GETs beside the Gate.

## Change rule

Require all five before adding or restoring anything.

1. Name the measured consumer.
2. Measure the cost of the missing capability.
3. Identify the guarantee served. S3 freshness alone never qualifies.
4. Say what can go or why the state space stays the same.
5. Add a regression test at the owning layer and update this decision.
