# TODO

Replica is een back-up (zie [docs/group.md](docs/group.md)). Wat hier staat,
verandert dat niet.

## `current` met `If-Match`

Een late `current`-PUT van een oude schrijver wijst tot de volgende
onderhoudsronde van de houder naar de generatie van die oude schrijver: een
compleet herstelpunt, maar zonder wat de houder sindsdien publiceerde
(`core/tests/late_put.rs`). Dicht is pas `current` met `If-Match` op de ETag
die de schrijver bij het begin van zijn snapshot las; dat vraagt een
versie-GET en een voorwaardelijke PUT in `Store`.

## Segmenten parallel uploaden

Downloads gaan in rondes tegelijk (`Store::get_all`, standaard 16 stromen in
`S3`). Uploads van een capture gaan nog na elkaar.

## Realtime replicatie naar een standby: later, als iets aparts

Niet in deze bibliotheek en niet via de store. Een idee voor dan: de
schrijver stuurt na iedere commit de gewijzigde pagina's rechtstreeks naar
een buur-node, gemerkt met lease-generatie, S3-generatie en de laatst
bevestigde sequence; de buur gebruikt die staart alleen als hij precies op de
S3-tip aansluit. S3 blijft de bron van waarheid.

## RISC-V

De apps bouwen voor RISC-V; ze zijn alleen onder ARM64-QEMU gedraaid.
