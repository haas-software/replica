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
SQLite draait in `locking_mode=EXCLUSIVE`. Een tijdelijk bestand (sorter,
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
app veilige handvatten; engine/verbinding/statement zijn geen Send/Sync.

`tools/qemu-persist.py` bewijst op HopOS/QEMU dat originele én herstelde
databases een harde emulatorstop overleven, met apps met de MMU aan
(`applib::mmu`). Hij test ook annuleren/heropenen. Dezelfde app linkt voor
ARM64 en RISC-V. Details/logs staan in de README. Volumeoverdracht zit in
HopOS/Hop.

## Contracten per module

| Pad | Gedrag en bewijs |
| --- | --- |
| `segment`, `dirty`, `manifest`, `time` | Bytegelijke vaste fixtures (`core/tests/fixtures`), SHA-256, nanoseconden, lengte-/versiecontrole vóór allocatie, aaneengesloten herstelplan |
| `tracking` | Marker ongeldig vóór write; dirty-logrecords duurzaam vóór DB-sync; twee slots, header als laatste; foutinjectie op iedere rewritefase |
| `marker`, `replication` | Previous/uncertain, onderdelen vóór manifest, exacte readback na onbekende PUT; een intentie gaat met dezelfde sleutel en bytes opnieuw |
| `capture` | Consistente lokale spool, per-segment snapshotpaginabereik, gebundelde reads; detectie van externe wijzigingen en ongedekte groei |
| `prepare` | Openen in vijf regels (zie [group.md](group.md)): ons eigen bevestigde of onderweg zijnde manifest gaat door, een lege, beschadigde of achterlopende store krijgt een nieuwe snapshot vanaf lokaal, anders wint de store (herstel, vervallen pagina's geteld); `open_local` zonder store voor een aansluitend leven; beschadiging onderscheiden van transportproblemen |
| `restore` | Scratch + verplichte verificatie, duurzame intent, oud journal weg, rename (één stap, duurzaam), intent weg; koude foutinjectie vóór/na publicatiefasen |
| `compact` | Vensters `(start,end]`, contiguous sequences, shrink/grow-uitvoer gelijk aan de vaste fixture en veilige verwijdervolgorde |
| `maintenance` | Bewaarschema (standaard 15m:2h, 1h:24h, 24h:168h) en jaar-0001-tijdanker, multilevel samenvoegen; alle twaalf afgebroken verwijderstappen blijven herstelbaar |
| `owner` | Prepare/VFS/Sync/Tick/Close samen, interval ook na fouten, herstelbeslissing duurzaam vóór nieuwe tracking, automatische reparatie met lineage |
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
capture/versturen/bevestigen en een permanente Close. De eigenaar roept de
store nooit aan; de host draait de leasetaak (`Lease::renew`), de pomp
(`Publication::send`) en het onderhoud vanuit zijn eigen executor. Er is geen
verborgen thread. Bewezen archiefschade en ongetrackte writes leiden naar een
nieuwe snapshot; transport blijft een retry met dezelfde intentie. Voorbij de
schrijfdeadline begint de VFS geen transactie en gaat er geen PUT meer uit.
`group::Group` doet dit voor meer databases onder één lease (zie
[group.md](group.md)).

`archive::points` somt behouden herstelpunten op met nanoseconden, current en
niveau, nieuwste eerst. Het resultaat is begrensd op maximaal 4.096 punten;
een overschrijding geeft een fout in plaats van een onvolledige lijst.
Beschadigde oude generaties blijven buiten de lijst, terwijl corrupt current
en transportfouten zichtbaar blijven. `archive::fetch` weigert de levende
DB, padaliassen en zijn sidecars; het publiceert pas na de integriteitscallback.
De host waarborgt ook hier exclusiviteit tegenover onderhoud.

Performanceverschillen zijn expliciet: één exclusieve lokale kopie in plaats
van meerdere korte leestransacties; sequentiële uploads (downloads in begrensde rondes); conservatieve
retransmissie van de dirty superset bij writes na capture; een volledige snapshot
als een manifest is gecommit maar de lokale marker na een crash achterloopt.
De snapshotlijst en
herstelplanner zijn wel begrensd en vermijden de eerdere volledige
paginanummervector respectievelijk een volledige metadatascan per commit.
Meet doorvoer en SQL-latency op een representatieve database voordat een
host overgaat. Een HopOS-app draait Replica in productie-achtige tests tegen
een echte S3-bucket, onder QEMU en op ijzer (Apple M4); de metingen staan bij
`replica_s3::STREAMS` en `APP_STREAMS` en in [group.md](group.md). Een
O6N-NVMe-run is niet gedaan.

De objectstore op HopOS heeft sinds v3.0.1 een transport voor een app-slot:
`replica_hopos::s3` (`leans3http::Http` over `leanhttps::WebDial` over
`applib::tcp::Dialer`, `MOZILLA_ROOTS`, de wandklok en `applib::rand::Rng`), met
de sleutels in de app (de env van de jobspec). Het bouwt voor ARM64 en RISC-V
en draait tegen een echte bucket vanuit QEMU en op ijzer (ARM64). De
andere weg, de
store-ops van Hop (`store_push/pull/list/drop`), vraagt een `Store`-adapter in
`replica-hopos`: een objectnaam los van het lokale spoolpad (de ABI kan het via
`data`; de `store_*`-helpers van `applib` niet, `Client::call` met een eigen
`Req` wel). In HopOS/Hop ontbreken nog gepagineerde listings boven 8 KiB
en een limiet vóór download. Hop is dan de eigenaar van S3-sleutels en
TLS.
