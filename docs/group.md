# Meer databases onder één lease: de groep

Wat elke app met meer databases per domein anders zelf moet bouwen
(21-11-2026, uit een HopOS-app met per klant een `main.db` en een bestand
per jaar; dat is hier een domein met databases).

## Indeling in de bucket

```text
<prefix>/<domain>/lease          de schrijverlease (hop-lease), één per domein
<prefix>/<domain>/<file>/...     een replica-namespace per database
```

Elke database is een eigen `owner::Replica` (`Replica::prepare_shared`); de
`Writer` uit `writer::claim` wordt gedeeld. Niet atomair over databases heen:
elke database publiceert op zijn eigen moment.

## Onderdelen

| Module | Wat |
| --- | --- |
| `group::Group` | Prepare per database (lui), lease bijhouden, publiceren in rust, backoff, fencing, sluiten |
| `group::release` | Lease terug bij het sluiten: na een transportfout nog twee keer, bij naam |
| `writer::renew_or_reclaim` | Vernieuwen; voorbij de schrijfdeadline heroveren zolang niemand de lease nam |
| `lanes` | `Offload` (de haak van de host: "draai dit op baan X"), `LaneSide`/`LaneStore` (de store van een baan kan de lease lezen: het onderhoud bevestigt hem vóór het weggooit); een `Job` is ondoorzichtig, de host draait hem met `Job::run` |
| `lanes::KeepLease` | De haak tussen de store van de eigenaar en zijn open groep: de waiter van de store houdt de lease bij terwijl één call wacht (`Group::with_keep_lease`) |
| `publications::Publications` | Gedeelde kijk op de capturenummers van de eigenaars |
| `follow::Follow` | Een lezer zonder lease die de publicaties van de schrijver volgt |
| `replica_hopos::lanes` | De banen op HopOS: `Lanes::spawn` start beide banen op eigen stacks (`Stacks`: leasebaan 2 MiB, databaan de maat van de host) en opent op elke stack de kant van de host; `Lanes::run` draait de jobs van één baan, `Lanes::owner` geeft de `OwnerLanes` als `Offload` |
| `replica_hopos::keep::Keeping` | De waiter op HopOS: wacht als `Wait`, en roept elke seconde van een wachtbeurt `KeepLease::keep` aan |
| `replica_hopos::s3::lease_store` | De store van de lease met `Dial::Forced`: de plek voor de geforceerde dial van lean/applib (nu nog gewoon) |

`group::Group` ligt bovenop `owner::Replica`; er is geen derde niveau. De
modules eronder (`prepare`, `replication`, `restore`, ...) zijn intern.

## Inbouwen

1. Claim de lease (`writer::claim` op `<prefix>/<domain>/lease`) vóór iets
   wordt opgehaald. Een `Role::Reader` maakt geen groep.
2. `Group::new(config, store, writer, millis, report)`; met banen
   `.with_offload(&lanes)` en `.with_keep_lease(&keep)` (de `KeepLease` die
   ook de waiter van de store van de eigenaar kreeg, zie "De lease tijdens
   één lange call"), en `.with_publications(rc)` als iemand wacht.
3. `Group::prepare(file, sync, &verify)` de eerste keer dat SQLite `file`
   opent. `verify` controleert een herstelde scratchdatabase en roept zijn
   derde argument aan tijdens de controle (`group::Ticking` om de opslag).
4. SQL via `Group::vfs(file, &mut handle)`; roep `Group::keep_lease` uit de
   `cooperate` van de opslag (de progresscallback van een lang statement).
5. Tussen twee verzoeken `Group::rest`; vóór het sluiten `Group::flush`.
   Alleen `Error::LeaseLost` betekent fencen. `Group::standing` zegt of
   writes moeten wachten (`Standing::Held(ms)`, een Retry-After).
6. Sluiten: SQL dicht, `Offload::settle(group::CLOSE_SETTLE_MS)`,
   `Group::close` en `group::release`.

`Report` krijgt elke herkansing (`retry`, met de oorzaak en `next_ms`), het
herstel (`recovered`), het verlies (`lost`, eenmaal), andere fouten, elke
publicatie en elke store-call van de eigenaar die langer duurde dan de marge
van de lease (`slow`, met hoe lang de laatste vernieuwing toen geleden was):
de host maakt er zijn logregels van.

## De lease tijdens één lange call

De eigenaar zet een vernieuwing op de leasebaan alleen als hij zelf loopt:
vóór elke store- en opslagcall van een herstel (`Group::prepare`), uit
`cooperate`. Eén call die langer wacht dan de marge van de lease (een
segment-GET die zijn budget vol maakt en opnieuw gaat) liet de lease verlopen
zonder dat iets het zei; het herstel liep minuten door en pas de prepare van
de volgende database vond hem verloren (23-11-2026, in een HopOS-app: een GET
van 39 s bij een lease van 30 s).

- **Bijhouden tijdens het wachten.** De store van de eigenaar wacht met een
  waiter die elke seconde `KeepLease::keep` aanroept (`Keeping` uit
  `replica_hopos::keep`, om zijn `Wait`), en de groep hangt zich eraan met
  `Group::with_keep_lease`: dezelfde vernieuwing als `Group::keep_lease`, op
  de leasebaan. Alleen met banen; zonder vernieuwt de eigenaar op zijn eigen
  store, en die wacht dan.
- **Snel falen.** Vóór en na elke store-call van een herstel of publicatie
  kijkt de groep of de lease nog staat. Is hij overgenomen of verlopen, dan
  stopt het herstel daar: `Error::LeaseLost` en `Report::lost` op die database
  en stap `prepare` (of `sync`), met de oorzaak `taken` of `expired`; een call
  langer dan de marge staat er vlak voor als `Report::slow`.
- **Rondes.** Een herstel haalt zijn segmenten in rondes die zich aan hun duur
  aanpassen; een ronde is nooit breder dan wat de store op dat moment geeft,
  zodat ze één wachtbeurt is en de controle erna echt na de ronde komt.

## Welke writes de store heeft

De eigenaar nummert zijn captures zelf: `Replica::begun` telt de captures van
dit leven, `Pending::capture` is het nummer van een capture, `Synced::capture`
het nummer dat gepubliceerd is en `Replica::confirmed` het hoogste. Een
hervatte upload van vóór een herstart is nummer 1 en bevat geen write van dit
leven. Wie wacht tot een write in de store staat, onthoudt `begun` op het
moment van de write en wacht tot `confirmed` erboven is. Met banen wordt een
capture in het ene rustmoment genomen en in een later gepubliceerd; een host
die zelf landingen telde, bevestigde zo een write die nog niet in de store
stond (21-11-2026). De groep zet de nummers per database in
`Publications`.

## Banen

Een S3-call parkeert de stack die hem doet. Met banen doet de eigenaar in
rust alleen lokaal werk, sinds v3.2.6 ook bij het manifest:

1. de capture;
2. `Replica::finish_begin` na een gelande upload: fencen, het manifest klaar,
   de marker duurzaam onzeker op zijn sequence;
3. `Replica::finish_end` nadat de databaan de PUT deed: de marker op de
   nieuwe sequence en de bevestiging van de tracking. Een mislukte PUT laat de
   marker onzeker. Sinds v3.2.9 zoekt de databaan dat op
   (`Replica::resolve_begin`, `Resolving::run`, `Replica::resolve_finish`):
   de eigenaar roept de store in rust nooit aan, ook niet voor een onzeker
   manifest (10-12-2026: rusten van 27 s terwijl de store niet antwoordde).
   De capture wacht tot de uitkomst terug is; SQL schrijft door.

De lease (v3.2.9):

- een vernieuwing voorbij de schrijfdeadline is eerst dezelfde ene
  voorwaardelijke schrijf op onze handle (`renew_or_reclaim`); pas als die
  verliest, lezen en heroveren. Een trage store kostte anders twee calls in
  de laatste derde van de lease;
- de backoff na een mislukte vernieuwing is hoogstens 1 s, los van die van
  de publicaties: een upload die faalt, houdt de lease niet op;
- een vernieuwing die na het eind van de termijn landt, houdt de lease (haar
  voorwaardelijke schrijf bewees dat niemand hem schreef);
- verliep hij toch, dan neemt `Group::adopt` de nieuwe lease van de host in
  gebruik zonder de databases opnieuw voor te bereiden, als die precies de
  onze opvolgde (`Writer::succeeds`): niemand anders schreef dan in de store.

Een lege database (0 bytes, door SQLite alleen aangemaakt) heeft niets te
publiceren: de capture geeft `None` en `Replica::has_changes` is `false` tot
er een write komt.

De leasebaan doet de vernieuwing, nooit achter een upload; de databaan de
uploads, de PUT van het manifest (`Publishing::put`, met een fence op de
gedeelde lease, en bij een snapshot `current`) en het onderhoud
(`owner::Config::background_maintenance` staat dan aan). Writes tijdens de
PUT blijven dirty, zoals writes tijdens de upload. Zonder banen doet
`Replica::finish` de drie stappen achter elkaar op de eigenaar; `Group::flush`
doet het manifest ook op de eigenaar.

## Toetsen

`core/tests/group.rs`: banen en capturenummers, een korte storing (backoff,
wachten voorbij de deadline, herovering met dezelfde generatie), vrijgeven bij
naam, een herstel langer dan de lease, een lezer die volgt.
`core/tests/keep_lease.rs`: één GET van 40 s in een herstel; zonder
`KeepLease` stopt het herstel daar (`slow`, dan `lost ... cause=expired`),
met vernieuwt de leasebaan tijdens de GET en komen beide databases binnen.
`core/tests/writer.rs`: `renew_or_reclaim` en de herovering in `renew_shared`.
`hopos/tests/lanes.rs`: de banen op echte stacks.
