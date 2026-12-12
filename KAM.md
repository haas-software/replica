# KAM — replica v4, the frozen backup profile

This document fixes the scope of replica v4: `replica-core`, `replica-sqlite`,
`replica-s3`, `replica-hopos` and the tools and apps in this repository. It
is not a list of what a SQLite-to-S3 replicator can do. It defines what this
repository **promises to do correctly**, deliberately narrows, and loudly
rejects.

KAM has three outcomes:

- **KEEP** — required by a measured consumer. Contractual; a defect blocks
  release.
- **ADAPT** — the need is real, but the boundary is deliberately smaller,
  explicit and safe.
- **MURDER** — no measured consumer. Removed with its state space; dependent
  input is rejected loudly.

Lean means less surface, not less correctness. Inside the profile the
formats, the fencing, the local durability and the bounds are complete.
Behavior outside it is neither a compatibility promise nor a TODO.

This file is normative for scope. `README.md` and `docs/` summarize it; a
contradiction is a documentation bug. Where the code on a branch is behind a
rule here, the rule is listed under "Pending in code" until it lands.

## Principle

> It is a backup, with care that nothing is written twice. It must be dead
> simple. It is not a real-time sync; no backup is real time. We pump as much
> as we can but accept loss. (Derek, 12-12-2026)

Two guarantees, no more:

1. **One active writer.** A lease of about 30 s in the store; an instance
   that cannot keep its lease stops writing.
2. **A restorable previous backup.** After any failed or aborted backup an
   empty node still opens the last complete restore point, even if an old
   request lands later.

The rules around them:

- Loss of the latest writes is accepted.
- The local SQLite file is the primary copy. It is never corrupted and never
  silently rolls back an acknowledged write while the instance runs on its
  volume.
- No request waits on S3.
- Real time to a standby is a separate future thing. It is never built into
  the backup path, and never through the store.

v3 grew layers that only tried to make S3 exact or current (release, resolve,
resume, adopt, follow). They produced the bugs of the v3.2.9 review and were
cut. "Making S3 exact" and "making S3 real-time" are not reasons in this
document.

**Measured consumers:**

| Consumer | Where | Uses |
|---|---|---|
| EasyFlor / EasySupport server and easybase | `kernel/tenant` (`replicated.rs`), `kernel/service` (HopOS), `kernel/s3host` | `group::Group` (several files, one lease), `writer` (claim, `Lease`, `Right`, `take_over`, `settled`), `lanes`, `publications`, `settle` / `open_local` / `create`, the restore in steps (`prepare::Restoring`, `prepare::install`), `prepare::mirror` (read mode), `host::{Dir, DirLease}`, `replica-s3` with the app `Gate`, `replica-hopos` (`Files`, `Wait`, `s3`, `lanes`), `replica-sqlite` with compression, `initialize_paged`, cached statements, read-only connections |
| seeder (`tools/seeds3` in the server repo: `seed-s3`, `inspect-s3`, `restore-bench`) | host, `std` | `owner::Replica` on a host directory to write a tenant in replica's format; `object::layout`, `manifest` to inspect; a restore to measure |
| haasbase | `hb-tenants`, `hb-platform` | one database per tenant on `owner::Replica`, the writer lease, maintenance, `archive::points_at` and `archive::fetch` (the restore-point list and a no-lease reader), `host::{Dir, DirLease}`, `replica-hopos` `Files` and `s3` |
| haasdrive | `hd-store` | two databases on `owner::Replica` under one lease; `replica-s3` and `object::Store` as its blob store (`get_all`, `list`, `delete`), `hash`, `replica-hopos` `Files` and `s3` |
| Spin | `crates/hopos`, `crates/host` | one database on `owner::Replica`, the writer lease, maintenance with `Schedule::parse`, `archive::points_at` and `archive::fetch`, the RISC-V build |
| this repository | `apps/sqlite-persist`, `apps/sqlite-smoke`, `apps/sqlite-bench`, `tools/` | the gate, the HopFS persistence proof and the benchmark |

haasbase, haasdrive and Spin build against a pre-v4 checkout. Their use
counts as a need (a database, a lease, a restore, a catalogue); the v3 calls
they make (`prepare_shared`, `renew_shared`, `release`, `sync`, `tick`,
`finish`, `Writer`) do not come back for them: they port to the v4 calls.
Code none of these use has no consumer.

## Deployment profile

Replica does this, concretely:

- **Lease.** One Hop lease object per domain in the bucket, claimed with a
  conditional PUT and never deleted. One lease task renews it and publishes
  one value, the `Phase` (`Valid(until)`, `Unconfirmed`, `Lost`). Everyone
  else only reads it. Every claim over an expired lease raises the
  generation: the fencing token is monotonic.
- **Writes gated at transaction start.** The VFS checks the right at the
  first journal write of a transaction and nowhere else. A transaction in
  flight finishes or rolls back locally.
- **Capture.** At rest (no statement, no open transaction, no hot journal)
  the owner copies the dirty pages to one local spool and makes the intent
  durable. Local work only.
- **The pump.** One publish path: capture, send, acknowledge. The pump sends
  on its own lane and checks the right before every PUT. The owner never
  calls the store.
- **The publication intent.** The manifest key and bytes are fixed at
  capture. A retry sends exactly the same key and bytes, also after a restart
  on the same volume, so a PUT that lands late changes nothing.
- **Open in five rules, never in a request.** A life that follows the
  previous life of its volume (local token equals the lease the claim found)
  opens locally without a store call. Otherwise each local file is compared
  with the store once, and no outcome keeps a database closed.
- **Restore.** One implementation and one mode: always to a scratch file,
  mandatory verification by the host (`PRAGMA integrity_check`), then one
  rename of that file over the destination under a durable intent: a
  restore is written once locally. Steppable, so a host
  runs it as a job; the install is in the same life as the steps.
- **Compaction and retention.** A separate job on the pump's lane, at most
  once a minute, fenced by a lease read before every series of DELETEs.
- **Mirror.** A reader without a lease restores each file in full at open
  and never follows.
- **Seeder.** A host tool writes a database into a bucket through the same
  owner, so there is one writer of the format.

Nothing in replica starts a thread, a timer or a store call by itself. The
host runs the lease task, the pump and the rest moments.

## Decision matrix

| Area | KEEP | ADAPT | MURDER |
|---|---|---|---|
| core: lease (`writer`) | Hop lease with CAS; one lease task; `Phase` in the `Right`; token raised on every claim; the local token (`take_over`, `settled`) | write window 2/3 of the TTL on a monotonic clock; an unanswered store is `Unconfirmed`, not lost; on revoke one last conditional write with `expires_at = now`, only when the data lane is idle | delete, release, token reset, adopt, regain, reclaim, shared renewal, a second claimer, `ReadOnly` storage (a reader's host has its own) |
| core: publish (`owner`, `replication`, `capture`, `tracking`) | capture, send, acknowledge; the durable intent; the right before every PUT; `put_new` on fixed keys; dirty tracking durable before the database sync; `Tracker` (haasbase) | sequential uploads; the whole dirty superset after a capture; an interrupted snapshot starts fresh; a snapshot read in steps follows a database that grows and is not published with a hole; no capture next to a hot journal | uncertain-manifest resolve, snapshot-upload resume, the three-step publish on the owner, the inline path, inline maintenance, the shadow (off-owner capture), the publish without a right (`Batch::capture`, `Batch::publish`, `Capture::read`), `Marker::repair_from` |
| core: open and restore (`prepare`, `restore`) | `open_local` for a following life; five rules otherwise; one steppable restore with host verification, always to scratch; the marker removed before the first restored page; a chain that ends at a raw manifest with a lower token than its predecessor and no later time; `adopt_local` (seeder, Spin) | `open_local` never creates a file; the store wins over unpublished local pages and says so; `settle` for a host that restores in steps; the install is one rename (`Storage::rename`), no copy | `Unproven`, `ForeignAhead`, any outcome that keeps a database closed, a second restore implementation, a second restore mode (straight into the destination), the count of dropped pages, a restore installed in a later life |
| core: maintenance (`maintenance`, `compact`) | compaction windows, retention schedule, generation cleanup, bounded deletes, the lease read before deletes, `current` moved back by the holder | at most once a minute; a late `current` of a dead writer is repaired here, not prevented | `current` with `If-Match`, maintenance inside a publish |
| core: group, lanes, publications | several databases under one lease; per database its own interval and backoff; `flush` says what is not published; capture numbers; `Publications::hold` (the server's year drill) | not atomic across databases; `flush` waits 1.5 s at most | `keep_lease`, `adopt`, `standing`, a registry lease beside the writer lease, `Group::prepare` (the host opens with `settle` / `open_local` / `create`) |
| core: reader | `prepare::mirror`: full restore at open (undecided, see below) | never follows | incremental `follow` |
| core: catalogue (`archive`) | `points_at` and `fetch` (haasbase, Spin) | at most 4,096 points; `fetch` refuses the live database | `points` without a caller, restore-point features beyond list and fetch |
| sqlite | SQLite 3.53.4 on a Rust VFS, one owner, `EXCLUSIVE`, `DELETE` journal, `synchronous=EXTRA`; fixed heap; many databases on one engine; page compression; read-only connections; cancellation | one core (`SQLITE_THREADSAFE=0`); locks kept in the VFS, no I/O | WAL, shared-cache, locks between owners, a second storage path |
| s3 | the `Store` over `leans3`: GET, PUT, `put_new`, DELETE, complete listings, rounds within the app `Gate`; the lease with quoted ETags and ghost objects | 16 streams per store, 4 per app; extra connections dropped at the first non-round call | multipart, retry inside the adapter, sizes from a listing, a timer for connections |
| hopos | `Files` (HopFS as SQLite storage, `xSync` is `OP_SYNC`), `Wait`, `s3` from an app slot, two lanes (lease, data) | one I/O path, write coalescing and read-ahead as measured in `docs/bench.md` | `keep` (the v3 keeper), a polled or blocking variant, the Hop `store_*` route |
| tools and apps | `tools/gate.sh`, `qemu-persist.py`, `qemu-smoke.py`, the bench trio | RISC-V builds, never run | tools that write the bucket format outside the owner |

The table is a summary; the sections below are normative.

## Lease

### KEEP

- `writer::claim` returns `Writer(Lease)` or `Reader`; an unreachable store
  is an error, not a role.
- The `Lease` belongs to one task. It renews with one conditional write on
  the last handle; on 412 it reads once: same owner and generation takes the
  handle, anything else is `Lost`.
- `Lost` is final. `Unconfirmed` is not: a renewal that lands, also after the
  term, proves nobody wrote the lease and makes the right `Valid` again with
  the same token.
- The lease object is never deleted. A claim over an expired lease raises
  the generation.
- Every manifest carries the token. Two raw manifests on one sequence are
  never `Corrupt`: the highest token wins, then the latest `at`.
- **Read-side fencing.** In one history the token never goes down and every
  manifest is made after its predecessor (`at` rises strictly). A raw
  manifest with a lower token than its predecessor (the snapshot or the raw
  before it) that was not made after it was written on a history the holder
  no longer had; the chain ends before it (`Layout::new`), so a restore
  gives the last holder's database and never a mix of two (guarantee 2).
  The token alone does not decide: an archive from before v4.0.0 has tokens
  that restarted at 1, in one history whose time goes on, and it stays
  whole. Token 0 (before tokens) is not compared.
- `take_over` says whether this life follows the volume's previous one. The
  local token moves at once when it follows, otherwise only at `settled`,
  after every local file passed `settle` or a restore.

### ADAPT

- **The write deadline runs on a monotonic clock.** The wall clock is used
  only for `expires_at` in the lease object.
- **Revoke writes once, when nothing is in flight.** On close the lease task
  writes the lease one more time with `expires_at = now`: conditional, same
  generation, no delete. Only when the data lane is idle at that moment (no
  job runs or waits, so no PUT of this writer can be in flight); otherwise,
  and if the write fails, the lease simply runs out (30 s). A successor
  claims at once after the write. This is not a release state: nothing
  waits for it and nothing reads it back. A host without lanes calls
  `Lease::expire` under the same rule.
- **A failed renewal** is tried again after 1 s and logs one line.
- **`replica-token`** holds the generation and the owner suffix, so the same
  generation claimed by another instance does not count as following.

### MURDER

Deleting the lease; `release` and `release_named`; the token that restarted
at 1; `Writer`, `renew_shared`, `renew_or_reclaim`, `reclaim_*`, `Held`,
`succeeds`; `Group::keep_lease`, `adopt`, `standing`; `Keeper`, `KeepLease`,
`replica_hopos::keep`; a lease of the host's registry beside the writer
lease; `writer::ReadOnly` (the server has its own read-only storage; nothing
else used it). v3 and v4 never run on one tenant: v3 deletes the lease.

## Publish

### KEEP

- `Replica::capture` at rest, `Publication::send` on the pump,
  `Replica::acknowledge` at rest. There is no other way to the store.
- `Tracker`: the SQL side of an owner for a host whose SQL task and sync
  task are two (haasbase).
- The intent (`.replica-pending`, version 2) is durable before the first
  PUT. Parts go before the manifest; `current` moves only for a snapshot.
- Fixed keys use `put_new`. An existing key with a higher token is
  `LeaseLost`.
- The tracking VFS makes the marker invalid before a write and the dirty log
  durable before the database sync. A write outside it is `ForeignWrite` and
  schedules a snapshot.
- Proven archive damage schedules a snapshot from local. A transport error
  is a retry of the same intent, never proof of damage.
- A protocol violation gives `Error::Busy` or `SQLITE_BUSY`, never a half
  change.

### ADAPT

- Uploads of one capture are sequential.
- Writes after a capture keep the whole dirty superset for the next one.
- An interrupted snapshot starts fresh; within one life a retry continues
  after the confirmed parts. No listing decides anything.
- **A snapshot read in steps is complete or not published.** Its first pass
  follows the page count of a database that grows meanwhile (SQLite does not
  write every page it adds, so the tracking does not know every new page),
  and `Plan::finish` refuses (`Gap`) a snapshot that did not read every page
  up to the final size: the previous restore point stays (guarantee 2).
- **No capture while a hot rollback journal exists.**
- `invalidate` keeps the last confirmed marker in `previous`.
- **Accepted loss:** a late `current` PUT of a writer that is gone points
  restores at that writer's complete snapshot until the holder's next
  maintenance moves it back; the holder's publications since are missing
  from a restore meanwhile. No `If-Match`. The bound on "late":
  - after a kill, or a close with a job still on the data lane: the lease
    runs out, so the PUT must land more than one TTL after the last renewal
    (a data call stays under a third of it);
  - after a close that found the data lane idle (the lease is written
    expired at once): only a PUT whose answer was lost earlier (its call
    timed out, its job ended) and that the store still commits after the
    successor's claim. A PUT in flight at the close no longer qualifies: it
    keeps the lane busy and the lease stands.

### MURDER

`Replica::sync`, `tick`, `begin`, `finish` and their halves; `Pending`,
`Publishing`, `Resolving`, `Staged`, `Uploaded`, `Manifesting`;
`replication::look`, `settle`, `resolve`; inline maintenance and
`Config::background_maintenance`; snapshot-upload resume. Decided in the v4
review: the shadow (`shadow.rs`, `Tracking::arm`/`disarm`, the VFS hook,
`.replica-shadow`), `Replica::marker()` (it can panic; `try_marker` stays),
and the unreachable overwrite-with-other-bytes branch of `put_manifest`.
Decided in the second review: the publish without a write right
(`Batch::capture`, `Batch::publish`, `Capture::read`: a second path beside
the owner's), `Tracking::acknowledge`, `take`, `put_back` and
`resume_capture`, `Intent::is_tried`, and `Marker::repair_from` (`previous`
says it; an older marker with the key still parses).

## Open and restore

### KEEP

The five rules of `prepare::reconcile`, in an open job or a year job:

1. no local file or marker: restore if the store has data, else bootstrap;
2. the tip of the store is our confirmed manifest: continue;
3. the tip is our pending manifest: acknowledge and continue;
4. the store is empty, damaged, or behind us in our own generation: a new
   snapshot from local;
5. otherwise the store wins: restore, and say that the local copy goes.

One restore, one mode: `restore::Restore` (begin, step, finish) always
writes a scratch file; `verify`, then `install` renames it over the
destination under a durable intent (`Storage::rename`: after a power cut the
destination is the old database or the restored one, never a mix). `prepare::Restoring` (begin, step, seal)
and `prepare::install` are the same with the marker, for a host that
restores in steps; `restore::stage` is the steps in one call (mirror,
archive). Fault injection at every local change. A crash gives a new restore
or a new snapshot, never an old marker on new pages.

`adopt_local`: a local file without a marker may take over an existing
replica, by explicit configuration (the server's seeder, Spin).

### ADAPT

- **`open_local` never creates or bootstraps a missing file.** It is for a
  file that is complete locally, or one the bucket does not have. Anything
  else goes through `prepare`.
- A host opens a year on attach only.
- Rule 5 drops local pages that were never published. That is the accepted
  loss, logged in one line (`Settled::Restore`, `Report::restored`); they
  are not counted.
- **The install is a rename, not a copy.** `Storage::rename(from, to)`
  replaces `to` in one step and is durable on return (host: `rename(2)` and
  an `fsync` of the directory; HopFS: `OP_RENAME` and a sync, HopOS 3.2.7).
  It protects guarantee 2 on the local side: a restore never leaves half a
  database, and a 32 GB tenant is written once, not twice. The intent stays
  for what lies beside the file: the old marker and journal go before the
  rename, the new marker comes after it. There is no copy path left.
- **A restore is installed in the life that began it.** Its seal carries the
  tip of that moment. A host does not keep a fetched file across a close of
  the domain: the next life begins the restore again (`Restoring::begin`
  drops an earlier seal). The read-side fencing is the net under that rule.

### MURDER

`Error::Unproven` and `Error::ForeignAhead`; any open in a request; a second
restore implementation (the server's `FileRestore` / `SlotFetch` copy goes;
the library's steps are the only restore); a second restore mode (pages
straight into a destination with nothing complete, with its own seal and its
own branch in `install`); the count of dropped pages (`Tracking::peek`,
`Prepared::dropped`, `Status::dropped`).

## Maintenance

### KEEP

Compaction into windows, the retention schedule, generation cleanup in a
safe order (snapshot manifest, other metadata, data), a delete budget per
round, and the lease read in the store before every series of DELETEs. The
generation `current` names is never cleaned up.

### ADAPT

At most once a minute, on the pump's lane, never inside a publish. A custom
schedule (`Schedule::parse`) stays for Spin.

### MURDER

Maintenance on the owner; `current` with `If-Match` (see the accepted loss).

## Group, lanes, publications

### KEEP

`Group` for several databases of one domain, each its own namespace;
`settle`, `open_local`, `create`; `rest` (local work only), `phase`,
`flush`, `close`; `Report` with `retry`, `failed`, `published`, `restored`;
`Publications` (`begun`, `confirmed`) for a host that waits until a write
is in the store, and `Publications::hold` for the server's year-file drill
(it goes when that drill goes).

### ADAPT

Not atomic across databases. One failing database does not hold up the
others. `flush` gives the pump a bounded moment and returns what is not
published; that stays durable locally.

### MURDER

`Group::prepare` and `group::Verify` (the open with the restore in one call:
the host restores in steps itself); every group path that touched the
lease.

## Reader and catalogue

- **Mirror: ADAPT, undecided.** `prepare::mirror` restores in full at open,
  writes no marker and never follows. Derek still chooses between keeping it
  so, or MURDER in favour of a no-lease fetch tool with the host running on
  local files. Until then it does not grow.
- **Catalogue: KEEP, narrow.** `archive::points_at` and `archive::fetch` have
  consumers (haasbase's restore-point list and reader, Spin). The server
  does not use them. `archive::points` had tests only and is gone.
- **MURDER:** incremental `follow`.

## sqlite, s3, hopos, tools

`replica-sqlite` is KEEP as it stands: one owner, rollback journals,
`synchronous=EXTRA`, the fixed heap, compression. WAL is MURDER: the database
file is the single source of truth for capture and restore.

`replica-s3` keeps one attempt per call (retry is the pump's backoff), the
app `Gate`, and the lease outside the gate. The backend must give strong
GET/LIST consistency, atomic PUT and honoured conditions; replica does not
invent them on a weaker store.

`replica-hopos` keeps one async storage path and two lanes; the lease task
reads the data lane before it writes a revoked lease expired. The forced
dial of the lease (`lease_store`, `Dial::Forced`) had no caller outside this
crate and is gone.

Tools: the gate is the release gate. A tool that writes the bucket goes
through `owner::Replica`.

## Numbers

| Number | Value | Reason |
|---|---|---|
| Lease TTL | 30 s (minimum 15 s) | the longest wait for a takeover, since nothing is released; 15 s still fits one renewal and one slow read |
| Renew interval | TTL/6 = 5 s | three chances inside the write window before writes stop |
| Renewal call budget | TTL/6 = 5 s | a call never outlives its own interval; the task never queues behind itself |
| Retry after a failed renewal | 1 s | sooner than the interval, without a loop on a dead store |
| Write window | 2/3 TTL = 20 s after the last confirmed renewal | the last third absorbs clock skew and a slow store before another node may claim |
| Data call budget | under TTL/3 minus clock skew (10 s) | a PUT checked at the deadline must land before the takeover; one that does not is what fencing is for |
| Publish interval | 15 s per database | the loss a consumer accepts; shorter buys no guarantee |
| Backoff | 1 s doubling, at most TTL/6 = 5 s, per database | a failing store is retried within one lease term |
| Flush | 1.5 s (`SETTLE_MS`) | a stop on HopOS has 2.5 s |
| Maintenance | at most once a minute, 128 DELETEs per series | housekeeping never competes with the pump |
| Retention | 15 min for 2 h, 1 h for 24 h, 24 h for 7 d; generations 28 d | the default schedule |
| Generation | 7 d: a full snapshot weekly | the snapshot is read in steps over rest moments (`owner::STEP_MS` = 25 ms before the next 4 MiB segment starts); measured 12-12-2026 on an M4 Pro, 3 GiB: 42 ms per step on average, 62 ms at most, where the whole capture held the owner 19.6 s |
| Segment | 4 MiB of pages | the part size of the stream measurements |
| Streams | 16 per store, 4 per app | measured 05-10-2026 (1: 10.6, 8: 53, 16: 69 MB/s) and 21-11-2026 (4, 8, 16 equal under load; the smallest within 20 %) |

A number changes only with its reason.

## MURDER, and why

What v4 removed, one line each:

- **Lease delete and release.** A deleted lease restarted at token 1 and gave
  two writers the same token.
- **Token reset.** Follows from the above; the token is monotonic now.
- **Uncertain-manifest resolve.** Tried to learn what S3 held after a lost
  answer; the fixed intent makes the answer irrelevant.
- **Snapshot-upload resume.** Needed sizes from a listing that S3 does not
  give; starting fresh costs time, not correctness.
- **Adopt, regain, reclaim.** Second ways to become writer; each was a state
  a claim already covers.
- **Three-step publish on the owner and the inline path.** Two publish paths
  with different failure states; the pump is the one.
- **Inline maintenance.** Store calls in the owner's rest moment.
- **`Unproven`, `ForeignAhead`.** Kept a database closed to protect S3; the
  local file is the primary copy.
- **Incremental `follow`.** A reader that tried to be current; a mirror
  restores in full.
- **The registry lease on the server.** A second lease that could disagree
  with the first.
- **The per-call fence in the VFS.** Refused a write mid-transaction and
  left the local file to a rollback.
- **The shadow.** Off-owner capture; nothing arms it.
- **`Replica::marker()`, the dead `put_manifest` branch.** Can panic,
  unreachable.
- **The second restore.** One restore in the library, steppable.
- **The second restore mode.** Pages straight into a destination with
  nothing complete: a second seal location and a second `install` branch for
  the same job.
- **The second publish path.** `Batch::capture` / `Batch::publish` sent
  without a write right; only tests used it.
- **`Group::prepare`, the dropped-pages count, `writer::ReadOnly`,
  `Marker::repair_from`, `Tracking::acknowledge` / `take` / `put_back` /
  `resume_capture`, `Intent::is_tried`.** No consumer.

## Pending in code

One pin: `Storage::rename` on HopOS needs HopOS 3.2.7 (`OP_RENAME`). Until
that tag exists, the workspace `Cargo.toml` patches `applib` and `sync` to a
local HopOS worktree (marked TEMPORARY) and the pins still read v3.2.6. A
release waits for the tag.

Otherwise nothing: the code on `lean-v4-fix2` (12-12-2026, after the second
review) is the scope above. What the two review rounds landed:

- the monotonic write deadline (`Storage::monotonic_millis`; the wall clock
  only for `expires_at`, and it never runs back for the lease); the token
  with the owner suffix; the revoke write (`Lease::expire`,
  `Lanes::revoked`), only when the data lane is idle; the 1 s renewal retry;
- `invalidate`, and every other path that starts a snapshot again, keeping
  the last confirmed publication in `previous` (`Marker::restart`);
- `open_local` without bootstrap (`prepare::create` is the explicit
  bootstrap); `settle` settles without opening;
- no capture next to a journal with a header (`capture::has_journal`);
- one steppable restore, always to scratch: `restore::Restore` under
  `prepare::Restoring` (begin, step, seal) and `prepare::install`; nothing
  at the destination changes before the restored copy is complete and
  verified, and then one rename installs it (`Storage::rename`, 12-12-2026);
- the generation lever: the generation stays 7 d and the snapshot is read in
  steps over rest moments (`owner::STEP_MS`), pages written meanwhile are
  read again as later parts of the same manifest, the first pass follows a
  database that grows, and a snapshot with a hole is not published. Measured
  on an M4 Pro, 3 GiB: whole on the owner 9.0 s (19.6 s compressed); in
  steps 42 ms per 4 MiB segment on average, 62 ms at most (compressed, an
  `fsync` per segment). This replaced the shadow;
- read-side fencing: the chain ends at a raw manifest with a lower token
  than its predecessor that was not made after it (`Layout::new`);
- removed in the first round: the shadow (`shadow.rs`, `arm`/`disarm`, the
  VFS hook, `.replica-shadow`), `Replica::marker()`, `Replica::settle`, the
  dead `put_manifest` branch, `archive::points`, `Lease::previous()`,
  `lease_store`, `Dial::Forced`, `transport_with`;
- removed in the second round: `Group::prepare` and `group::Verify`;
  `Batch::capture`, `Batch::publish`, `Capture::read`; the direct restore
  mode (`restore::is_complete`, the `direct` flag); the dropped-pages count
  (`Tracking::peek`, `Prepared::dropped`, `Status::dropped`);
  `writer::ReadOnly`; `Marker::repair_from`; `Tracking::acknowledge`, `take`,
  `put_back`, `resume_capture`; `Intent::is_tried`.

Kept for a measured consumer:

- `Tracker`: haasbase hands it to its SQL task while the `Replica` lives
  with its sync task (`Replica::vfs` needs the `Replica` at hand).
- `Publications::hold`: the server's year-file drill (`EASYFLOR_YEAR_DRILL`,
  ring `qemu-easyflor-years.sh`) holds `main.db` back with it. It goes when
  that drill goes.
- `adopt_local`: the server's seeder (`tools/seeds3`) adopts a migrated file
  that has no marker; Spin has it as a setting.
- `Synced::expired_objects`: the server does not read it; Spin logs it in
  its maintenance line.
- `archive::points_at` and `archive::fetch` (haasbase), `Schedule::parse`
  (Spin).

Not yet decided: the mirror (Derek).

## Consumer obligations

- The host runs the lease task on its own stack, connections and timer. It
  never waits behind an upload or a request.
- The host calls `settled` only after every local file passed `settle` or a
  restore.
- The host installs a restore in the life that began it and drops a fetch
  under way when the domain closes.
- The host writes the lease expired at a close (`Lanes::revoked`,
  `Lease::expire`) only when none of its store calls can be in flight.
- The host verifies every restore with real SQLite.
- The host never opens in a request and never calls the store from a rest
  moment.
- The host keeps one store call inside the budgets above.
- The host supplies a reliable UTC clock, a monotonic clock and real entropy.

## Change rule

Something comes back, or is added, only with all of:

1. the measured consumer that needs it;
2. a measurement of what its absence costs;
3. the guarantee it serves: one writer, or a restorable previous backup.
   "Making S3 exact" and "making S3 real-time" are never reasons;
4. what it removes, or why the state space does not grow;
5. a regression test at the owning layer and the updated decision here.

Without all five it stays out. That is not an unfinished replicator; it is
the boundary that keeps the backup reviewable.
