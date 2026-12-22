# Meer databases onder één lease: de groep

*De scope staat normatief in [KAM.md](../KAM.md): wat blijft, wat bewust
kleiner is, wat weg is, de getallen en de regel voor iets nieuws. Dit document
vat samen; waar het afwijkt, geldt KAM.*

Het is een back-up, met zorg dat niets dubbel geschreven wordt. Geen realtime
sync: we pompen zoveel we kunnen en aanvaarden verlies van de laatste writes.
De lokale SQLite-database is de primaire kopie. Twee garanties, meer niet:

1. **Eén actieve schrijver.** Een lease van ~5 min in de store; wie zijn lease
   niet kan bijhouden, stopt met schrijven.
2. **Een herstelbaar vorig herstelpunt.** Na elke mislukte of afgebroken
   back-up opent een lege node het laatste complete herstelpunt, ook als een
   oud verzoek later nog landt.

## Versie 4

Herontwerp naar die twee garanties (12-12-2026, na de review van v3.2.9).

- **Lease.** Geen vrijgave en geen delete meer: sluiten trekt het recht
  lokaal in. Is de databaan dan leeg, dan schrijft de leasetaak de lease
  nog één keer, verlopen; anders loopt hij af. Elke claim over een verlopen lease verhoogt
  de generatie (het token is monotoon). **v3 en v4 mogen niet samen op één
  tenant draaien** (v3 verwijdert de lease en begint weer bij token 1). Het
  formaat van het leaseobject is ongewijzigd.
- **Formaten.** Manifest en marker ongewijzigd. Het lokale record
  `.replica-pending` is nu versie 2; een v1-record wordt genegeerd. Nieuw
  lokaal bestand per volume: `replica-token`. Een archief met twee
  raw-manifesten op één sequence is leesbaar (hoogste token, dan de laatste
  `at`), ook archieven van vóór v4.
- **Weg.** `Error::Unproven`, `Error::ForeignAhead` (geen uitkomst houdt een
  database dicht), het hervatten van een snapshot-upload, `follow` (een lezer
  herstelt volledig: `prepare::mirror`), `Writer`, `renew_shared`,
  `renew_or_reclaim`, `release`, `Group::keep_lease/adopt/standing`,
  `KeepLease`, `replica_hopos::keep`, `replication::resolve`, inline
  onderhoud.

## Indeling in de bucket

```text
<prefix>/<domain>/lease                      de schrijverlease, één per domein; nooit verwijderd
<prefix>/<domain>/<file>/current             de generatie waaruit hersteld wordt
<prefix>/<domain>/<file>/generations/<g>/    snapshot, L0/<sequence>-<at>.json, vensters, data/
```

Elke database is een eigen namespace en een eigen `owner::Replica`. Niet
atomair over databases heen: elke database publiceert op zijn eigen moment.

## De lease: één taak, één waarde

`writer::claim` geeft een `Lease`. Die is van de leasetaak van de host en van
niemand anders: `Lease::renew` elke `Lease::every_ms()` (TTL/6), met een
store-call die hoogstens zo lang duurt. De taak publiceert één waarde, de
`Phase`, in het `Right` dat de VFS, de pomp, het onderhoud en de host lezen.

| Fase | Betekenis |
| --- | --- |
| `Valid(tot)` | Schrijven mag tot 2/3 termijn na de laatste bevestigde vernieuwing |
| `Unconfirmed` | Deadline voorbij, de store antwoordde niet: niets begint (geen transactie, geen PUT); een vernieuwing die alsnog lukt maakt hem weer `Valid`, zelfde token |
| `Lost` | De store noemt een andere houder, of de eigenaar sloot: blijvend |

De VFS kijkt alleen aan het begin van een transactie; een lopende transactie
maakt lokaal af. De pomp en het onderhoud kijken vlak vóór elke PUT en DELETE.
Op HopOS is de leasebaan de leasetaak (`Lanes::keep`, `Lanes::keep_lease`).

## De pomp: intentie, versturen, bevestigen

1. `Replica::capture` (in rust, lokaal): het beeld naar de spool en de
   intentie duurzaam; de manifestsleutel en -bytes liggen vast.
2. `Publication::send` (databaan): delen, manifest, bij een snapshot
   `current`. Mislukt het, dan gaat later precies dezelfde sleutel met
   dezelfde bytes opnieuw: een PUT die laat landt, verandert niets.
3. `Replica::acknowledge` (in rust): de marker op de nieuwe sequence.

Tijdens een rustmoment blijft alle I/O lokaal. Elke database heeft zijn eigen interval
en backoff (hoogstens dat interval en hoogstens TTL/2); een database die
faalt, houdt de andere niet op.
Het onderhoud loopt apart op dezelfde baan, alleen als er iets te doen is en
met hoogstens 128 store-calls per ronde; een mislukte ronde wacht langer (tot
een kwartier) en houdt de publicaties niet op. De eigenaar leest de sleutels
van zijn generatie één keer per leven en houdt daarna zelf bij wat er staat.
Staat er bij dat lezen een raw-commit boven zijn bevestigde sequence, dan
stopt het onderhoud vóór de eerste wijziging met `Gap` en volgt een nieuwe
snapshot. De lease wordt vóór de eerste DELETE van elke ronde gelezen.
Na een invalidatie wacht een verse snapshot tot een kwartier na het begin
van de generatie die hij vervangt (`step=snapshot-held`, één regel).
`Report` noemt de stap waar een ronde was (`maintain-list`, `-audit`,
`-merge`, `-prune`, `-generations`) en bij een mislukte store-call ook de
call, zijn sleutel en wat de store zei.

Wie op een write wacht, onthoudt daarna `Publications::begun(file)` en wacht
tot `Publications::count(file)` dat nummer voorbij is.

Bij `Group::flush` delen lokale capture en wachten op de pomp één monotone
deadline van 1,5 s. Een begonnen lokale stap mag afmaken. De uitkomst noemt
de bestanden met ongepubliceerde wijzigingen. Die blijven lokaal duurzaam.

## Openen: nooit in een verzoek

Na de claim zegt `writer::take_over(volume, &lease)` of dit leven aansluit op
het vorige van het volume. Generatie en achtervoegsel van de eigenaar in
`replica-token` moeten beide overeenkomen met de aangetroffen lease.

- **Aansluitend:** `Group::open_local(file, sync)`, zonder één store-call. Het
  lokale bestand is de waarheid; een increment dat onderweg was gaat opnieuw
  de deur uit (zelfde sleutel en bytes), een onderbroken snapshot begint
  opnieuw. `open_local` is voor een bestand dat lokaal compleet is; hij maakt
  nooit een bestand aan. Een bestand dat de bucket ook niet heeft, begint met
  `Group::create`.
- **Anders:** `Group::settle(file, sync)` in de open-job of een jaar-job,
  vijf regels:

| | Toestand | Gevolg |
| --- | --- | --- |
| 1 | Geen lokaal bestand of marker | Herstellen als de store iets heeft, anders beginnen |
| 2 | De tip is ons bevestigde manifest | Doorgaan |
| 3 | De tip is ons manifest dat onderweg was | Bevestigen, doorgaan |
| 4 | Store leeg, beschadigd, of achter in onze eigen generatie | Nieuwe snapshot vanaf lokaal |
| 5 | Anders | De store wint: herstellen; `Report::restored(file)` meldt dat de lokale kopie vervalt |

`Group::settle` doet de regels zonder het herstel en zonder te openen
(`false`: de store wint, niets is veranderd): de host herstelt zelf in
stappen (`prepare::Restoring`, daarna `prepare::install`, in hetzelfde
leven) en opent met `Group::open_local`. Per bestand loopt er één herstel
tegelijk; daar zorgt de aanroeper voor. Een herstel gaat altijd naar een
scratchbestand; `install` controleert het en zet het met één rename op de
plaats van het bestand (`Storage::rename`: het bestand is op elk moment het
oude of het herstelde, en een herstel wordt lokaal één keer geschreven), na
het weghalen van de marker van de oude kopie: een crash erna geeft een
nieuw herstel of een nieuwe snapshot, nooit de oude marker op nieuwe pagina's.
Sluit het domein vóór `install`, dan begint het volgende leven het herstel
opnieuw: een host bewaart geen herstel over een sluiting heen.

**Het token:** sluit het leven aan, dan legt `take_over` het nieuwe token
meteen vast. Anders blijft het token staan tot de host
`writer::settled(volume, &right)` aanroept, nadat elk lokaal bestand door
`settle` of een herstel ging. Een leven dat eerder eindigt, laat het volume
zoals het was: het volgende vergelijkt opnieuw.

Een **spiegel** is een alleen-lezen ontwikkelkopie van productie.
`prepare::mirror` herstelt bij openen het volledige bestand uit `current`
zonder lease of marker. Bij `false` ontbreekt het bestand in de store.
De host opent de kopie met `open_read_only` of `open_read_only_with`.

## Inbouwen

1. `writer::claim` op `<prefix>/<domain>/lease`; een `Role::Reader` maakt geen
   groep. De `Lease` naar de leasetaak, `take_over` op het volume.
2. `Group::new(config, store, lease.right(), millis, mono, report, &lanes)`;
   `.with_publications(rc)` als iemand wacht.
3. Per bestand `settle` of het herstel, dan `open_local`; `create` voor een
   bestand dat nog nergens bestaat (zie boven).
4. SQL via `Group::vfs(file, &mut handle)`.
5. Tussen twee verzoeken `Group::rest` (alleen lokaal werk); alleen
   `Error::LeaseLost` betekent sluiten. `Group::phase` zegt of writes wachten.
6. Sluiten: SQL dicht, `Group::flush`, `Group::close`, dan
   `Lanes::revoked`. Geen vrijgave en geen delete: de leasetaak schrijft de
   lease nog één keer met `expires_at = nu` zodra elke job die bij de
   intrekking op de databaan stond gelopen heeft (dan is er geen PUT meer
   onderweg). Een app die stopt, wacht daarop binnen zijn gratie
   (`Lanes::handing_back`); eindigt hij eerder, dan loopt de lease af.

`Report`: `retry` (met oorzaak en `next_ms`), `failed`, `published`,
`restored`.

## Toetsen

- `core/tests/open_rules.rs`: aansluiting, elke regel, `settle`, een herstel
  met stroomuitval op elk moment.
- `core/tests/prepare.rs`, `prepare_foreign.rs`: de regels op formaatniveau en
  met een tweede schrijver.
- `core/tests/late_put.rs`, `review_late_put.rs`: een PUT (segment, manifest,
  `current`) die na de timeout landt.
- `core/tests/group.rs`: capturenummers, storing en backoff, flush, de fasen
  van de lease, herstel op een andere node, spiegel, openen zonder store.
- `core/tests/writer.rs`: claim, vernieuwing, `take_over`.
- `core/tests/review_*.rs`: de bevindingen van de review van v3.2.9.
- `hopos/tests/lanes.rs`: de banen op echte stacks.

De nep-bucket van de toetsen (`core/tests/support`) is zo streng als S3: een
listing geeft geen groottes, en een PUT kan na een timeout alsnog landen
(`Bucket::late`, `Bucket::land`). `host::Dir` (de store in een map) geeft in
een listing wel groottes; niets in de bibliotheek leest ze.
