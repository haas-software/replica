# Replica: contracten en aansluiting

*De scope staat normatief in [KAM.md](../KAM.md); dit document beschrijft de
contracten per module daarbinnen. Waar het afwijkt, geldt KAM.*

Uitgangspunten: één eigenaar, `no_std + alloc`, faalbare allocaties en
Git-tags over repo-grenzen. `replica-core` en `replica-s3` verbieden unsafe;
`replica-hopos` staat het alleen toe op de stacks van de banen
(`Lanes::spawn`).

## SQLite op HopOS: één async opslagpad

Er ontbraken twee HopOS-functies, geen SQLite-formaat. Beide zitten sinds SDK
`v3.0.0-alpha.16` in de gewone Git-tag. De huidige pins (HopOS, Lean en Hop)
staan in de README onder "Versions and pins".

Replica gebruikt Hop sinds `v3.0.9` voor het expliciete JSON-bytebudget en Lean
sinds `v3.1.11` voor delimiterlistings van generatieprefixen. Deze functies staan in
de gepubliceerde libraries; een afnemer hoeft alleen Replica te includen.

- De C-stack moet kunnen wachten op async system-I/O terwijl de app-executor
  het netwerk blijft pompen. `applib::stacktask::Task` bewaart die stack;
  `Suspender::wait` parkeert en hervat hem. Geen geneste executor en geen
  opnieuw uitgevoerde SQL als vervanging voor voortzetten.
- `xSync` en journalverwijdering vragen een bevestigde HopFS-barrière.
  `OP_SYNC` gaat naar de filesystemactor, commit en device-flush.
  `Client::sync` herhaalt een call met een onzekere uitkomst niet.
  SQLite `synchronous=EXTRA` laat ook de journalunlink volgen door een sync
  van de oudermap.

Er is één pad: iedere VFS-callback (open, read, write, truncate, sync, size,
delete, exists) wacht via `replica_sqlite::asynchronous::Bridge` en
`replica_hopos::Wait` met `Suspender::wait` op de async system-client. Geen
blokkerende of gepolde variant ernaast. SQLite-locks vragen geen I/O: de VFS
houdt het lockniveau in C bij, want er is precies één eigenaar van de map, en
SQLite draait in `locking_mode=EXCLUSIVE`; de opslag zegt standaard ja
(`Storage::lock`). Een gedeelde verbinding (`Engine::open_shared_with`, meer
lees-schrijfverbindingen op één bestand) draait in NORMAL met
`journal_mode=PERSIST` en een journal dat open blijft: daar beslissen de
opslagen samen over de sloten. Een tijdelijk bestand (sorter,
temp-B-tree) krijgt van de VFS een naam `etilqs_` plus zestien hexcijfers in
dezelfde map en verdwijnt bij sluiten.

`replica-hopos::Files` bezit zijn system-client, met 16 generatienummers voor
open bestanden, canonieke relatieve namen en maximaal 1 MiB per I/O-stap. Per
schrijfbaar bestand bundelt hij aaneengesloten writes tot 256 KiB in één call
(weggeschreven vóór sync, lees, truncate, stat en close: de duurzaamheid blijft
die van xSync), en bij een sequentiële lees leest hij een venster vooruit (64 KiB
verdubbelend tot 512 KiB) dat een write erin meeneemt. Er zijn zestien vensters,
één per stroom: een lees hoort bij het venster waar hij op aansluit (vooruit of
dalend), anders bij het langst ongebruikte; zo leest de merge van SQLite's
sorter (tot zestien PMA's door elkaar, elke lezer 4 KiB per keer) per PMA
aaneengesloten. `Stats::snapshot` telt callbacks en calls; `apps/sqlite-bench`
drukt het verschil per stap af, met `cpm` (rondes per MiB; 256 is één per
pagina).
Timeout, transportfout of protocolfout maakt die eigenaar onbruikbaar.
`AsyncStorage::invalidate` en de bridge doen hetzelfde bij annulering.
De C-progresscallback laat ook CPU-SQL periodiek parkeren; annuleren geeft
SQLITE_INTERRUPT, waarna engine/statements op hun eigen stack worden gesloten.

`Task::new` blijft unsafe: de aanroeper bewijst voldoende stackruimte en moet
na Cancelled terugkeren. De slot-heap heeft geen guard pages. SQLite's unieke
globale C-initialisatie is eveneens expliciet unsafe. Daarbuiten gebruikt de
app veilige handvatten. Verbinding en statement zijn geen Send/Sync; de engine
is Sync en niet Send (zie "SQLite's mutexen").

`tools/qemu-persist.py` bewijst op HopOS/QEMU dat originele én herstelde
databases een harde emulatorstop overleven, met apps met de MMU aan
(`applib::mmu`). Hij test ook annuleren/heropenen. Dezelfde app linkt voor
ARM64 en RISC-V. Details/logs staan in de README. Volumeoverdracht zit in
HopOS/Hop.

## SQLite's mutexen: meer cores op één engine

SQLite is gebouwd met `SQLITE_THREADSAFE=2`. De start van de engine kiest één
keer (`replica_sqlite::Threads`, `Engine::initialize_with`):

- `Threads::One` (ook `initialize` en `initialize_paged`): alles op de core
  die de engine startte. SQLite neemt geen enkele mutex
  (`SQLITE_CONFIG_SINGLETHREAD`). Een open vanaf een andere core faalt met
  `SQLITE_MISUSE`.
- `Threads::Many`: meer cores van één app mogen tegelijk verbindingen openen
  (`Engine::open_with`), onder de mutexen hieronder.

Een `Engine` is `Sync`. Een `Connection` is `!Send`: openen, gebruiken en
sluiten op één core. Starten en stoppen van de engine doet één core, alleen.
Er is één heap en één paginapool voor alle cores.

Met `SQLITE_OS_OTHER` kiest SQLite zelf mutexen die niets doen
(`sqlite3.c:18419-18427`). `sqlite/c/bridge.c` zet de echte, vóór elke andere
config (`SQLITE_CONFIG_MUTEX` in `replica_sqlite_init`): een spinslot op een
C11-atomic, met de houder erin. De houder is de core (aarch64: `MPIDR_EL1`,
zoals applib; riscv64: één core per slot) en op de host de thread. De twaalf
statische mutexen zijn gewoon, een dynamische is gewoon of recursief naar wat
SQLite vraagt.

**De regel: een taak parkeert nooit met een SQLite-mutex in de hand.** Een
spinslot wacht door te draaien. Parkeert een taak in een opslagcallback met een
mutex, dan wacht een tweede taak op dezelfde core er voor altijd op.
`bridge.c` maakt daar een trap van (`mutex_take`: de core ziet zichzelf als
houder van een gewone mutex), geen stille hang. Wie SQLite of de shim wijzigt,
houdt dus elke sectie onder een mutex vrij van opslagcallbacks (`Storage::*`,
`cooperate`), en gebruikt voor eigen globale staat `SQLITE_MUTEX_STATIC_APP1`
of een atomic, kort en zonder aanroep erin.

Het bewijs, per mutex, voor de gevendorde SQLite 3.53.4 (`vendor/sqlite`, de
hashes in `SOURCE.json`; regelnummers van `sqlite3.c`). Bij een nieuwe
SQLite-versie loopt iemand deze lijst opnieuw na.

| Mutex | Secties | Aanroepen naar buiten |
| --- | --- | --- |
| `STATIC_MAIN` | VFS-lijst: `sqlite3_vfs_find` 27665-27670, `_register` 27710-27720, `_unregister` 27734-27736; `sqlite3_initialize` 187608-187626 en 187695-187702; `removeFromSharingList` 76066-76085 | geen (lijstwerk; in `initialize` de heap) |
| `STATIC_MEM` | `sqlite3Malloc` 31778-31780, `sqlite3_free` 31873-31877, `sqlite3Realloc` 32004-32027, de heapgrenzen 31580-31592 en 31620-31628, `sqlite3_status64` 25160-25166 | memsys5. Het alarm laat de mutex eerst los (`sqlite3MallocAlarm` 31696-31698). memsys5 neemt zelf geen mutex zolang de geheugenstatistiek aan staat (29914-29917) |
| `STATIC_LRU` | elke pcache1-methode: 58464-58866 (`pcache1Create` tot `pcache1Destroy`), `sqlite3PcacheReleaseMemory` 58925-58935 | alleen de heap, en daarvoor laat pcache1 de mutex los (58131-58137, 58232-58236). In heel `pcache1.c` (57683-58965) staat geen VFS- of pager-aanroep; de spill (`pagerStress`) loopt erbuiten |
| `STATIC_PMEM` | `pcache1Alloc` 58030-58053, `pcache1Free` 58068-58086 | geen |
| `STATIC_PRNG` | `sqlite3_randomness` 35437-35479 | **het zaad: `xRandomness` van de standaard-VFS (35456), één keer.** `replica_sqlite_init` zaait daarom zelf, vóór er een verbinding of tweede core is; daarna is deze sectie alleen rekenwerk |
| `STATIC_VFS1` (= `TEMPDIR`) | `PRAGMA temp_store_directory` 145810-145838 | `xAccess` van de verbinding (145817) met `SQLITE_ACCESS_READWRITE`, alleen hier gebruikt. `vfs_access` antwoordt dan zelf "nee" zonder de opslag te vragen: de VFS kent geen mappen, de pragma geeft "not a writable directory" |
| `STATIC_OPEN`, mutex per `BtShared` | 75847-76046, 72945-73025 | alleen met shared cache; die staat uit (geen URI's, geen `SQLITE_OPEN_SHAREDCACHE`) |
| `STATIC_VFS1` in memdb, mutex per memdb | 55502-55537, 55865-55908 | alleen op de VFS `memdb`; elke verbinding opent op haar eigen VFS |
| `STATIC_MAIN` voor auto-extensies | 144010-144122 | niet aangeroepen |
| dynamisch: de init-mutex (recursief) | `sqlite3_initialize` 187617, 187648-187690 | alleen bij de start: `sqlite3_os_init` registreert de VFS, geen opslagcallback |
| dynamisch: `db->mutex` | - | bestaat niet: elke verbinding opent met `SQLITE_OPEN_NOMUTEX` (`open_on`; `sqlite3.c:190755`) |
| `STATIC_APP1` (de shim) | `connection`, `vfs_list`, `vfs_count` in `bridge.c` | geen: de open en het sluiten zelf lopen erbuiten |

De toets `sqlite/src/held.rs` telt het na: in elke opslagcallback (alle twaalf
soorten, met spill, sorter naar tijdelijke bestanden, rollback en `VACUUM`)
houdt de aanroeper nul statische mutexen vast, behalve het zaad in
`initialize`. `sqlite/tests/cores.rs` draait vier
threads op één engine (inserts, scans, een tweede verbinding open en dicht);
met `SQLITE_THREADSAFE=0` gaf dat SIGSEGV.

Gemeten op één thread (19-12-2026, host, release, om en om, 12 runs per
variant, laptop onder load 48; beste / mediaan in ms):

| Werk | v4.0.3 | `Threads::One` | `Threads::Many` |
| --- | --- | --- | --- |
| 100.000 inserts met I/O | 129 / 224 | 117 / 145 | 110 / 148 |
| 200 scans met I/O | 5.233 / 5.597 | 4.634 / 5.601 | 4.980 / 5.542 |
| 30.000 inserts in de cache | 13,8 / 14,0 | 13,9 / 14,1 | 14,0 / 14,2 |
| 30.000 keer prepare | 27,7 / 28,1 | 28,0 / 28,5 | 28,2 / 28,8 |
| sortering, een allocatie per record | 33,6 / 34,5 | 34,4 / 50,0 | 35,9 / 37,0 |

Met I/O valt het verschil in de ruis. In de cache kost `Many` 1 tot 7 % en
`One` 1 tot 2 % (de lege mutex-aanroepen blijven in de C-code staan).

## Contracten per module

| Pad | Gedrag en bewijs |
| --- | --- |
| `segment`, `dirty`, `manifest`, `time` | Bytegelijke vaste fixtures (`core/tests/fixtures`), SHA-256, nanoseconden, lengte-/versiecontrole vóór allocatie, aaneengesloten herstelplan |
| `tracking` | Marker ongeldig vóór write; dirty-logrecords duurzaam vóór DB-sync; twee slots, header als laatste; foutinjectie op iedere rewritefase |
| `marker`, `replication` | Previous/uncertain, onderdelen vóór manifest, exacte readback na onbekende PUT; een intentie gaat met dezelfde sleutel en bytes opnieuw |
| `capture` | Consistente lokale spool, per-segment snapshotpaginabereik, gebundelde reads; detectie van externe wijzigingen en ongedekte groei |
| `prepare` | Openen in vijf regels (zie [group.md](group.md)): ons eigen bevestigde of onderweg zijnde manifest gaat door, een lege, beschadigde of achterlopende store krijgt een nieuwe snapshot vanaf lokaal, anders wint de store (herstel, vervanging gemeld); `open_local` zonder store voor een aansluitend leven; beschadiging onderscheiden van transportproblemen |
| `restore` | Scratch + verplichte verificatie, duurzame intent, oud journal weg, rename (één stap, duurzaam), intent weg; koude foutinjectie vóór/na publicatiefasen |
| `compact` | Vensters `(start,end]`, contiguous sequences, shrink/grow-uitvoer gelijk aan de vaste fixture en veilige verwijdervolgorde |
| `maintenance` | Bewaarschema (standaard 15m:2h, 1h:24h, 24h:168h) en jaar-0001-tijdanker, multilevel samenvoegen; alle twaalf afgebroken verwijderstappen blijven herstelbaar |
| `owner` | Openen, VFS, capture, bevestiging en sluiten, interval ook na fouten, herstelbeslissing duurzaam vóór nieuwe tracking, automatische reparatie met lineage |
| `archive` | Begrensde catalogus met nanoseconden; offline Fetch weigert levende DB en sidecars, verificatie vóór publicatie |
| `writer` | Hop-lease met CAS: tweede node is lezer, één leasetaak (`Lease::renew` elke TTL/6) die de `Phase` publiceert, schrijfdeadline op twee derde TTL, verloren PUT-antwoord alleen voor de eigen eigenaar, geen vrijgave, elke claim over een verlopen lease een hogere generatie, het lokale token (`take_over`), read-only opslag |
| `replica-s3` | Lean SigV4, begrensde streaming-GET en complete listings; annulering vergiftigt het transport |

Bij generatieopruiming gaat eerst het snapshotmanifest weg, daarna de overige
metadata, daarna data. Een fout stopt de ronde. De door `/current` aangewezen
generatie wordt nooit opgeruimd. Oude onvolledige pogingen verdwijnen na een dag;
complete generaties volgen de ingestelde retentie.

De bron is één eigenaar en één namespace. Geen padaliassen of externe schrijver,
geen WAL en geen onbeheerste SQL-wijzigingen aan de journal-/syncinstellingen.
De lokale filesystembarrières en remote atomic-PUT/strong-GET/LIST zijn voorwaarden,
geen gedrag dat Replica bovenop een zwakkere backend kan verzinnen.

## Levensloop en aansluiting

Dit is een bibliotheek. `owner::Replica` verbindt de levensloop: openen
vóór SQLite (`open_local` of `prepare`), een geleende tracking-VFS voor SQL,
capture/versturen/bevestigen en een permanente Close. Een rustmoment doet alleen
lokaal werk. De host draait de leasetaak (`Lease::renew`), de pomp
(`Publication::send`) en het onderhoud vanuit zijn eigen executor. Er is geen
verborgen thread. Bewezen archiefschade en ongetrackte writes leiden naar een
nieuwe snapshot; transport blijft een retry met dezelfde intentie. Voorbij de
schrijfdeadline begint de VFS geen transactie en gaat er geen PUT meer uit.
`group::Group` doet dit voor meer databases onder één lease (zie
[group.md](group.md)).

`archive::points_at` somt behouden herstelpunten op met nanoseconden, current en
niveau, nieuwste eerst. Het resultaat is begrensd op maximaal 4.096 punten;
een overschrijding geeft een fout in plaats van een onvolledige lijst.
Beschadigde oude generaties blijven buiten de lijst, terwijl corrupt current
en transportfouten zichtbaar blijven. `archive::fetch` weigert de levende
DB, padaliassen en zijn sidecars; het publiceert pas na de integriteitscallback.
De host waarborgt ook hier exclusiviteit tegenover onderhoud.

De eigenaar leest een snapshot in stappen met ruimte voor SQL ertussen.
Na een gewone bevestiging blijven alleen latere wijzigingen dirty. Bij
herhaling van een opgeslagen intentie na herstart blijft de hele dirty set
staan. Uploads gaan achter elkaar, downloads in begrensde rondes.

Meet doorvoer en SQL-latency op een representatieve database voordat een
host overgaat. Een HopOS-app draait Replica in productie-achtige tests tegen
een echte S3-bucket, onder QEMU en op ijzer (Apple M4); de metingen staan bij
`replica_s3::STREAMS` en `APP_STREAMS` en in [group.md](group.md). Een
O6N-NVMe-run is niet gedaan.

De objectstore op HopOS heeft sinds v3.0.1 een transport voor een app-slot:
`replica_hopos::s3` (`leans3http::Http` over `leanhttps::WebDial` over
`applib::tcp::Dialer`, `MOZILLA_ROOTS`, de wandklok en `applib::rand::Rng`), met
de sleutels in de app (de env van de jobspec). Het bouwt voor ARM64 en RISC-V
en draait tegen een echte bucket vanuit QEMU en op ijzer (ARM64).
