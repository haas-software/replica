# TODO

Replica is een back-up. [KAM.md](KAM.md) bepaalt de scope; iets hier komt er
alleen in via de wijzigingsregel daar.

## Buiten de scope (KAM)

- **`current` met `If-Match`:** niet. Een late `current`-PUT van een dode
  schrijver is aanvaard verlies; het onderhoud van de houder zet hem terug
  (`core/tests/late_put.rs`).
- **Segmenten parallel uploaden:** uploads van een capture gaan na elkaar.
  Terug alleen via de wijzigingsregel, met een meting.
- **Realtime naar een standby:** iets aparts, later; niet in deze bibliotheek
  en niet via de store.

## RISC-V

De apps bouwen voor RISC-V; ze zijn alleen onder ARM64-QEMU gedraaid.
